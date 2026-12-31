// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "rgw_perf_counters.h"
#include <boost/redis/config.hpp>
#include <boost/version.hpp>
#include <memory>
#include "rgw_sal_d4n.h"

namespace rgw { namespace sal {

// 随机串生成器把传入长度的最后一位留给终止符，这里实际生成 31 个字符。
static constexpr uint8_t OBJ_INSTANCE_LEN = 32;

// 复制时只剥掉当前一层桶包装，允许缺省桶指针。
static inline Bucket* nextBucket(Bucket* t)
{
  if (!t)
    return nullptr;

  // 非空参数必须来自过滤桶，转换后直接借用下层句柄。
  return dynamic_cast<FilterBucket*>(t)->get_next();
}

// 下层复制和写入工厂需要与自身驱动匹配的对象。
static inline Object* nextObject(Object* t)
{
  if (!t)
    return nullptr;
  
  // 非空对象须为过滤对象，解包不会转移所有权。
  return dynamic_cast<FilterObject*>(t)->get_next();
}

// 构造阶段描述本地分区，目录连接留到初始化阶段启动。
D4NFilterDriver::D4NFilterDriver(Driver* _next, boost::asio::io_context& io_context, bool admin) : FilterDriver(_next),
												   io_context(io_context), 
												   y(null_yield)
{
  rgw::cache::Partition partition_info;
  // 将持久化路径和分区标识交给本地缓存驱动。
  partition_info.location = g_conf()->rgw_d4n_l1_datacache_persistent_path;
  partition_info.name = "d4n";
  partition_info.type = "read-cache";
  // 预留字节数从文件系统可用空间中扣除。
  partition_info.reserve_size = g_conf()->rgw_d4n_l1_datacache_disk_reserve;
  // 将管理模式传入 SSD 驱动，分区由过滤驱动持有。
  cacheDriver = std::make_unique<rgw::cache::SSDDriver>(partition_info, admin);
}

// 默认析构释放成员，连接取消由显式停机路径派发。
D4NFilterDriver::~D4NFilterDriver() = default;

// 让三个目录和淘汰策略共用 Redis 连接及网关事件循环。
int D4NFilterDriver::initialize(CephContext *cct, const DoutPrefixProvider *dpp)
{
  namespace net = boost::asio;
  using boost::redis::config;

  // 用串行执行器承接连接操作，连接生命周期可跨越初始化调用。
  conn = std::make_shared<connection>(boost::asio::make_strand(io_context));
  // 对象目录按版本排序，块目录记录位置，桶目录按名字列举。
  objDir = std::make_unique<rgw::d4n::ObjectDirectory>(conn);
  blockDir = std::make_unique<rgw::d4n::BlockDirectory>(conn);
  bucketDir = std::make_unique<rgw::d4n::BucketDirectory>(conn);
  // LFUDA 同时访问本地分区和共享目录，初始上下文为 null_yield。
  policyDriver = std::make_unique<rgw::d4n::PolicyDriver>(conn,
							  cacheDriver.get(),
							  "lfuda",
                                                          this->y);

  // 地址按首个冒号拆成主机和端口。
  std::string address = cct->_conf->rgw_d4n_address;
  config cfg;
  cfg.addr.host = address.substr(0, address.find(":"));
  cfg.addr.port = address.substr(address.find(":") + 1, address.length());
  cfg.clientname = "D4N.Filter";

  // 这里只检查拆出的字段是否为空，不验证端口格式或连通性。
  if (!cfg.addr.host.length() || !cfg.addr.port.length()) {
    ldpp_dout(dpp, 0) << "D4NFilterDriver::" << __func__ << "(): Endpoint was not configured correctly." << dendl;
    return -EDESTADDRREQ;
  }

// 两种 Boost 接口都由完成处理器持有连接，异步启动不等待握手成功。
#if BOOST_VERSION >= 108900
  conn->async_run(cfg, net::consign(net::detached, conn));
#else
  conn->async_run(cfg, {}, net::consign(net::detached, conn));
#endif

  // 基类包装下层的区域信息，供通过本过滤器访问区域配置的请求使用。
  FilterDriver::initialize(cct, dpp);

  // 管理模式跳过分区目录的创建和启动清理，此处未检查 SSD 初始化返回值。
  cacheDriver->initialize(dpp);
  // LFUDA 恢复分区记录，启用写缓存时通过 next 回写，初始化错误未向上传递。
  policyDriver->get_cache_policy()->init(cct, dpp, io_context, next);

  //setting the connection pool size and other parameters
  uint64_t rgw_redis_connection_pool_size = dpp->get_cct()->_conf->rgw_redis_connection_pool_size;
  // 局部变量遮蔽同名成员，后续驱动取池接口不会读到这里创建的池。
  std::shared_ptr<rgw::d4n::RedisPool>redis_pool = nullptr;
  // 容量为零时目录接收空池，可使用共享连接。
  if(rgw_redis_connection_pool_size>0){
      redis_pool = std::make_shared<rgw::d4n::RedisPool>(&io_context, cfg, rgw_redis_connection_pool_size);
      ldpp_dout(dpp, 10) << "redis connection pool created with " << rgw_redis_connection_pool_size << " connections "  << dendl;
  }

  // 三个目录各自保留池引用，初始化到此直接返回成功。
  objDir->set_redis_pool(redis_pool);
  blockDir->set_redis_pool(redis_pool);
  bucketDir->set_redis_pool(redis_pool);
  
  return 0;
}

// 从下层取得用户并把句柄所有权交给过滤包装。
std::unique_ptr<User> D4NFilterDriver::get_user(const rgw_user &u)
{
  std::unique_ptr<User> user = next->get_user(u);

  return std::make_unique<D4NFilterUser>(std::move(user), this);
}

// 从桶创建对象时保留本层桶，后续按桶 ID 构造缓存键。
std::unique_ptr<Object> D4NFilterBucket::get_object(const rgw_obj_key& k)
{
  std::unique_ptr<Object> o = next->get_object(k);

  return std::make_unique<D4NFilterObject>(std::move(o), this, filter);
}

// 已有桶信息时直接包装下层返回的桶。
std::unique_ptr<Bucket> D4NFilterDriver::get_bucket(const RGWBucketInfo& i)
{
  return std::make_unique<D4NFilterBucket>(next->get_bucket(i), this);
}

// 加载结果由下层返回码决定，输出指针本身不能证明成功。
int D4NFilterDriver::load_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
				 std::unique_ptr<Bucket>* bucket, optional_yield y)
{
  std::unique_ptr<Bucket> nb;
  // 让下层解析桶标识和元数据。
  const int ret = next->load_bucket(dpp, b, &nb, y);
  // 即使加载失败也构造包装，调用方须先检查返回码。
  *bucket = std::make_unique<D4NFilterBucket>(std::move(nb), this);
  return ret;
}

// 建桶只转发给下层，桶目录的名字在写对象时加入。
int D4NFilterBucket::create(const DoutPrefixProvider* dpp,
                            const CreateParams& params,
                            optional_yield y)
{
  return next->create(dpp, params, y);
}

// 先组装缓存页，再按请求范围决定是否与后端页合并。
int D4NFilterBucket::list(const DoutPrefixProvider* dpp, ListParams& params, int max,
                          ListResults& results, optional_yield y)
{
  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " params.marker.name: " << params.marker.name << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " params.marker.instance: " << params.marker.instance << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " params.end_marker.key: " << params.end_marker.name << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " max: " << max << dendl;

  // 零额度直接成功，不访问目录也不改写结果。
  if (max == 0) {
    return 0;
  }

  //Get objects from cache
  // 桶目录提供名字，对象目录只在展开版本时使用。
  auto bucketDir = this->filter->get_bucket_dir();
  auto objDir = this->filter->get_obj_dir();
  std::vector<rgw_obj_key> objects;
  std::vector<rgw_bucket_list_entries> entries;

  // 两侧分别保留截断状态和续列位置。
  ListResults cache_results;
  ListResults store_results;
  // 仅写缓存模式从目录补充可能尚未回写的名字。
  if (g_conf()->d4n_writecache_enabled) {
    cache_results.is_truncated = false;
    // 带前缀时按模式扫描，过滤后才能确定本页条数。
    if (!params.prefix.empty()) {
      std::string pattern = params.prefix + "*";
      /* zscan does not always take into account COUNT as smaller sizes of ordered set are stored as one sequential blob of memory
        so the entire set might be returned regarless of value of COUNT.
        also valid values of cursor are only zero during start of iteration and cursor returned by previous zscan call
        Refer: https://valkey.io/commands/scan/ */
      // 扫描游标只在本轮查询内部使用，对外仍返回对象标记。
      uint64_t cursor = 0, next_cursor = 0;
      int num_objs = 0;
      // 同页只消费一次实例标记，另存最后一个版本供跨名字续列。
      bool instance_marker_processed = false;
      std::string last_version;
      // 目录接口按值接收 next_cursor，内部解析出的下一游标未传回这里。
      do {
        std::vector<std::string> temp_objects;
        // 请求多取一项以探测是否还有内容，实际返回量仍需自行限制。
        auto ret = bucketDir->zscan(dpp, this->get_bucket_id(), cursor, pattern, (max + 1), temp_objects, next_cursor, y);
        // 目录缺失按结束处理，其他错误阻止返回不完整页。
        if (ret < 0 && ret != -ENOENT) {
          ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " zscan failed with ret: " << ret << dendl;
          return ret;
        }
        //filter elements before marker (exclude marker from output)
        std::string last_element_processed;
        // 折叠公共前缀或把名字移入普通条目之前，先保留完整名字用于续列。
        for (auto it = temp_objects.begin(); it != temp_objects.end(); it++) {
          last_element_processed = *it;
          // 列版本时若名字相同且带实例标记，虽不执行 continue，也进不了下方展开版本的 else。
          if (!params.marker.name.empty() && *it <= params.marker.name) {
            if (*it != params.marker.name || !params.list_versions || params.marker.instance.empty()) {
              continue;
            }
          } else {
            // 只查前缀之后的分隔符，避免把请求前缀本身折叠。
            auto pos = it->find(params.delim, params.prefix.length());
            if (!params.delim.empty() && pos != std::string::npos) {
              std::string delim_str = it->erase((pos + 1), (it->length() - 1));
              ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " delim_str: " << delim_str << dendl;
              // 一个公共前缀占一个名额，同时预填后端页的前缀表。
              if (cache_results.common_prefixes.find(delim_str) == cache_results.common_prefixes.end()) {
                cache_results.common_prefixes.emplace(std::make_pair(delim_str, true));
                store_results.common_prefixes.emplace(std::make_pair(delim_str, true));
                num_objs++; //all objects under a common prefix are counted as one
              }
            } else {
              std::vector<std::string> temp_versions;
              //if params.list_versions is given, get the versions of the object
              // 版本列举还要按桶和转义后的名字查实例集合。
              if (params.list_versions) {
                std::string objName = *it;
                // special handling for name starting with '_'
                // 首字符为下划线时再加一个，与最新头的目录命名一致。
                if (objName[0] == '_') {
                  objName = "_" + *it;
                }
                rgw::d4n::CacheObj dir_obj = rgw::d4n::CacheObj{
                  .objName = objName,
                  .bucketName = this->get_bucket_id(),
                };
                std::string start;
                // 没有待消费的实例标记时从倒序结果首项开始。
                if (params.marker.instance.empty() || instance_marker_processed || params.marker.name.empty()) {
                  start = "0";
                } else {
                  if (!instance_marker_processed) {
                    std::string member = params.marker.instance;
                    std::string index;
                    // 这里直接将正序排名用作倒序查询的起点，查排名失败即终止。
                    auto ret = objDir->zrank(dpp, &dir_obj, member, index, y);
                    if (ret < 0) {
                      ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " zrank failed with: " << ret << dendl;
                      return ret;
                    }
                    ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " start: " << index << dendl;
                    start = index;
                    // 后续名字不再沿用这个实例位置。
                    instance_marker_processed = true;
                  }
                }
                // 取到集合末尾，再由本页剩余名额截断版本序列。
                auto ret = objDir->zrevrange(dpp, &dir_obj, start, "-1", temp_versions, y);
                if (ret < 0 && ret != -ENOENT) {
                  ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " zrevrange failed with ret: " << ret << dendl;
                  return ret;
                }
              } //params.list_version
              if (!temp_versions.empty()) {
              for (auto version_it = temp_versions.begin(); version_it != temp_versions.end(); version_it++) {
                std::string version = *(version_it);
                // 记住本批最后一个实例，供跨名字分页时设置标记。
                if (std::next(version_it) == temp_versions.end()) {
                  last_version = *version_it;
                }
                rgw_bucket_list_entries entry;
                entry.flags = rgw_bucket_dir_entry::FLAG_VER;
                // 以本次返回的首个版本设置当前标志，后续项带版本标记。
                if (version_it == temp_versions.begin()) {
                  entry.flags |= rgw_bucket_dir_entry::FLAG_CURRENT;
                } else {
                  entry.flags |= rgw_bucket_dir_entry::FLAG_VER_MARKER;
                }
                // rgw_obj_key 的双参数构造按常量引用复制，两处 move 不会清空源字符串。
                rgw_obj_key key{std::move(*it), std::move(*version_it)};
                entry.key = std::move(key);
                entries.emplace_back(entry);
                num_objs++;
                // 若在同一名字中途耗尽名额，续列需要同时保存名字和实例。
                if (num_objs == max) {
                  if (std::next(version_it) != temp_versions.end()) {
                    cache_results.is_truncated = true;
                    cache_results.next_marker.instance = version;
                    cache_results.next_marker.name = last_element_processed;
                  }
                  break; //break from the 'for' loop that processes temp_versions
                }
              }
            } else {
                // 普通候选项只填写名字，此处没有初始化版本标志。
                rgw_bucket_list_entries entry;
                entry.key.name = std::move(*it);
                entries.emplace_back(entry);
                num_objs++;
              }
            }
          }
          // 批内还有名字时才需要在此补充截断标记。
          if (num_objs == max) {
            if (std::next(it) != temp_objects.end()) {
              // 优先保留版本循环给出的精确位置。
              if (cache_results.next_marker.empty()) {
                cache_results.is_truncated = true;
                cache_results.next_marker.name = last_element_processed;
                if (cache_results.next_marker.instance.empty() && params.list_versions) {
                  cache_results.next_marker.instance = last_version;
                }
              }
              break; //break from the 'for' loop that processes temp_objects
            }
          }
        }
        /* break if next_cursor is 0 which means end of ordered set or if no entries are found in ordered set
           or if num_objs after filtering is equal to max */
        // 调用方的下一游标仍为零，即使本批过滤后未满也会退出。
        if ((next_cursor == 0) || (ret == -ENOENT) || (num_objs == max)) {
          if ((num_objs == max) && (next_cursor != 0)) {
            // 这里按对象数组下标取标记，公共前缀占用的名额不在该数组内。
            if (cache_results.next_marker.empty()) {
              cache_results.is_truncated = true;
              cache_results.next_marker.name = entries[(max - 1)].key.name;
            }
          }
          break;
        }
        // 只有收到非零游标才会推进到这里，当前按值传参无法满足该条件。
        cursor = next_cursor;
      } while(next_cursor != 0);
    } else { //no prefix is specified
      std::string start;
      // 无前缀时使用字典序范围，减号表示从最小成员开始。
      if (params.marker.name.empty()) {
        start = "-";
      } else {
        // 有实例时包含同名对象以便续列版本，否则排除已返回的名字。
        if (!params.marker.instance.empty()) {
          start = "[" + params.marker.name;
        } else {
          start = "(" + params.marker.name;
        }
      }
      int num_objs = 0;
      bool instance_marker_processed = false;
      std::string last_version;
      // 公共前缀会合并多个名字，因此一次范围查询未必填满一页。
      do {
        std::vector<std::string> temp_objects;
        ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " zrange start is: " << start << dendl;
        // 查询上界不设限，额外一个成员用来判断截断。
        auto ret = bucketDir->zrange(dpp, this->get_bucket_id(), start, "+", 0, (max + 1), temp_objects, y);
        // 名字集合不存在可以结束，其他目录错误向上传递。
        if (ret < 0 && ret != -ENOENT) {
          ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " zrange failed with ret: " << ret << dendl;
          return ret;
        }
        ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " params.delim: " << params.delim << dendl;
        std::string last_element_processed;
        // 保存未裁剪的名字，供下一批设置开区间下界。
        for (auto it = temp_objects.begin(); it != temp_objects.end(); it++) {
          last_element_processed = *it;
          auto pos = it->find(params.delim);
          // 从名字开头查找分隔符，匹配项折叠为公共前缀。
          if (!params.delim.empty() && pos != std::string::npos) {
            std::string delim_str = it->erase((pos + 1), (it->length() - 1));
            ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " delim_str: " << delim_str << dendl;
            // 只给首次出现的公共前缀计数，两侧结果共享这批前缀。
            if (cache_results.common_prefixes.find(delim_str) == cache_results.common_prefixes.end()) {
              cache_results.common_prefixes.emplace(std::make_pair(delim_str, true));
              store_results.common_prefixes.emplace(std::make_pair(delim_str, true));
              num_objs++; //all objects under a common prefix are counted as one
              // 当页尾是公共前缀时，尝试越过该组名字再探测下一项。
              if (num_objs == max) {
                uint64_t cursor = 0, next_cursor = 0;
                //get all the keys matching with delim_str so as to find the last element which will be the next marker
                do {
                  std::vector<std::string> delim_objects;
                  std::string delim_pattern = delim_str + "*";
                  // 按当前公共前缀取匹配成员，扫描异常直接终止列举。
                  auto ret = bucketDir->zscan(dpp, this->get_bucket_id(), cursor, delim_pattern, 10, delim_objects, next_cursor, y);
                  if (ret < 0 && ret != -ENOENT) {
                    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << " zscan failed with ret: " << ret << dendl;
                    return ret;
                  }
                  // 只在扫描结束且本批非空时用末项构造续列位置。
                  if ((next_cursor == 0) || (ret == -ENOENT)) {
                    if (!delim_objects.empty()) {
                      cache_results.next_marker.name = delim_objects.back();
                      std::string start = "(" + cache_results.next_marker.name;
                      std::vector<std::string> one_object;
                      // 从选定名字之后再取一项，有结果才置截断标志。
                      auto ret = bucketDir->zrange(dpp, this->get_bucket_id(), start, "+", 0, 1, one_object, y);
                      if (ret < 0 && ret != -ENOENT) {
                        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << " zrange failed with ret: " << ret << dendl;
                        return ret;
                      }
                      if (one_object.size() >= 1) {
                        cache_results.is_truncated = true;
                      } else {
                        cache_results.is_truncated = false;
                      }
                    }
                    break;
                  }
                  // 此处即使取得非零游标也会把循环条件清零，不会继续扫描下一批。
                  cursor = next_cursor;
                  next_cursor = 0;
                } while(next_cursor != 0);
              } //end-if num_objs == max
            } //end-if cache_results.common_prefixes
          } else {
            std::vector<std::string> temp_versions;
            //if params.list_versions is given, get the versions of the object
            // 仅版本请求需要再读取该名字的版本序列。
            if (params.list_versions) {
              std::string objName = *it;
              // special handling for name starting with '_'
              // 转义前导下划线以匹配对象目录键。
              if (objName[0] == '_') {
                objName = "_" + *it;
              }
              rgw::d4n::CacheObj dir_obj = rgw::d4n::CacheObj{
                .objName = objName,
                .bucketName = this->get_bucket_id(),
              };
              std::string start;
              // 首次遇到有效实例标记才换算排名，其余对象从零开始。
              if (params.marker.instance.empty() || instance_marker_processed || params.marker.name.empty()) {
                start = "0";
              } else {
                if (!instance_marker_processed) {
                  std::string member = params.marker.instance;
                  std::string index;
                  // 取实例的正序排名，失败时无法继续定位本页。
                  auto ret = objDir->zrank(dpp, &dir_obj, member, index, y);
                  if (ret < 0) {
                    ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " zrank failed with: " << ret << dendl;
                    return ret;
                  }
                  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " start: " << index << dendl;
                  start = index;
                  instance_marker_processed = true;
                }
              }
              // 将排名直接传给倒序范围查询，集合缺失则保留名字候选。
              auto ret = objDir->zrevrange(dpp, &dir_obj, start, "-1", temp_versions, y);
              if (ret < 0 && ret != -ENOENT) {
                ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " zrevrange failed with ret: " << ret << dendl;
                return ret;
              }
            } //params.list_version
            if (!temp_versions.empty()) {
              // 每个版本独占一项，循环中保留当前版本副本供分页。
              for (auto version_it = temp_versions.begin(); version_it != temp_versions.end(); version_it++) {
                std::string version = *(version_it);
                if (std::next(version_it) == temp_versions.end()) {
                  last_version = *version_it;
                }
                rgw_bucket_list_entries entry;
                entry.flags = rgw_bucket_dir_entry::FLAG_VER;
                // 当前标志按返回顺序分配，未另查最新头。
                if (version_it == temp_versions.begin()) {
                  entry.flags |= rgw_bucket_dir_entry::FLAG_CURRENT;
                } else {
                  entry.flags |= rgw_bucket_dir_entry::FLAG_VER_MARKER;
                }
                // 构造函数复制名字和实例，分页时仍可从原迭代器取同名对象的名字。
                rgw_obj_key key{std::move(*it), std::move(*version_it)};
                entry.key = std::move(key);
                entries.emplace_back(entry);
                num_objs++;
                // 名额用完且还有版本时，尝试同时返回实例和名字。
                if (num_objs == max) {
                  if (std::next(version_it) != temp_versions.end()) {
                    cache_results.is_truncated = true;
                    cache_results.next_marker.instance = version;
                    cache_results.next_marker.name = *it;
                  }
                  break; //break from the 'for' loop that processes temp_versions
                }
              }
            } else {
              // 未展开版本时仅设置名字，随后批量读取头。
              rgw_bucket_list_entries entry;
              entry.key.name = std::move(*it);
              entries.emplace_back(entry);
              num_objs++;
            }
          }
          // 即使本批还有对象也不能超过请求上限。
          if (num_objs == max) {
            if (std::next(it) != temp_objects.end()) {
              //could have been set due to delimiter processing
              // 分隔符或版本逻辑已提供名字时保留其位置。
              if (cache_results.next_marker.name.empty()) {
                cache_results.is_truncated = true;
                cache_results.next_marker.name = last_element_processed;
                if (cache_results.next_marker.instance.empty() && params.list_versions) {
                  cache_results.next_marker.instance = last_version;
                }
              }
            }
            break; //break from the 'for' loop that processes temp_objects
          }
        } //for - processes temp_objects
        //break from while loop if max+1 elements have been found or there are no more elements in the ordered set
        // 缺失或空批次表示无需推进字典序下界。
        if ((num_objs == max) || (ret == -ENOENT) || temp_objects.empty()) {
          ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " Breaking out! " << dendl;
          ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " num_objs " << num_objs << dendl;
          ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " ret " << ret << dendl;
          break;
        }
        //adjust start to begin from the last element of objects, and exclude that element
        // 排除本批最后处理的原始名字，避免再次折叠同一批。
        start = "(" + last_element_processed;
      } while(num_objs <= max);
    } //end - else

    // 名字和版本集合只提供候选键，列表元数据来自偏移和长度都为零的头。
    rgw::d4n::BlockDirectory* blockDir = this->filter->get_block_dir();
    std::vector<std::string> dir_blocks_objNames; 
    int remainder_size = entries.size();
    size_t j = 0, start_j = 0;
    // 分批将候选键转换为块查询，分别跟踪构造位置和结果位置。
    while (remainder_size > 0) {
      auto batch_size = std::min(max, remainder_size);
      std::vector<rgw::d4n::CacheBlock> blocks(batch_size);
      start_j = j;
      for (auto i = 0; i < batch_size; i++) {
        ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " objects[j]: " << entries[j].key.name << dendl;
        ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " remainder_size: " << remainder_size << dendl;
        // 显式 null 版本需要独立别名，普通 OID 会省略它。
        if (entries[j].key.instance == "null") {
          blocks[i].cacheObj.objName = "_:null_" + entries[j].key.name;
        } else {
          blocks[i].cacheObj.objName = entries[j].key.get_oid();
        }
        blocks[i].cacheObj.bucketName = this->get_bucket_id();
        ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << " blocks[i].cacheObj.objName: " << blocks[i].cacheObj.objName << dendl;

        // 删桶需要保留请求顺序，以核对返回的头属于哪个名字。
        if (return_blocks) {
          dir_blocks_objNames.push_back(blocks[i].cacheObj.objName);
        }
        j++;
      }
      // 批量读取头失败时无法补全列表元数据。
      auto ret = blockDir->get(dpp, blocks, y);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " blockDir->get() returned error: " << ret << dendl;
        return ret;
      }

      unsigned int i = 0;
      // 按返回顺序将每个头与原候选项配对。
      for (auto block : blocks) {
	    if (return_blocks) {
          // 此处同时用名字数组大小和当前名字的字符数限制下标。
          if (i >= dir_blocks_objNames.size() || i >= block.cacheObj.objName.size()) {
	        ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " Unable to construct list of cached blocks." << dendl;
            return -EINVAL;
          }
          // 仅接受名字完全匹配的删桶记录，错位即返回参数错误。
          if (dir_blocks_objNames[i] == block.cacheObj.objName) {
	        dir_blocks.insert(std::make_pair(dir_blocks_objNames[i], block));
          } else {
	        ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " Error constructing list of cached blocks while handling object " << dir_blocks_objNames[i] << dendl;
            return -EINVAL;
          }
        }
        i++;

        // 空头跳过输出，但仍推进候选游标。
        if (block.cacheObj.objName.empty()) {
          start_j++;
          continue;
        }
        rgw_bucket_dir_entry entry;
        entry.key.name = entries[start_j].key.name;
        // special handling for name starting with '_'
        // 输出到桶索引条目时再转义前导下划线。
        if (entry.key.name[0] == '_') {
          entry.key.name = "_" + entries[start_j].key.name;
        }
        // 版本标志来自候选项，删除标记则来自头记录。
        entry.key.instance = entries[start_j].key.instance;
        entry.flags = entries[start_j].flags;
        if (block.deleteMarker) {
          entry.flags |= rgw_bucket_dir_entry::FLAG_DELETE_MARKER;
        }
        // 用 CACHE 标识来源，两个长度字段都取目录记录的计费大小。
        entry.meta.storage_class = "CACHE";
        entry.meta.size = block.cacheObj.size;
        entry.meta.accounted_size = block.cacheObj.size;
        try {
          // 将十进制秒还原为修改时间，转换异常只记录而不丢弃条目。
          double time = std::stod(block.cacheObj.creationTime);
          entry.meta.mtime = ceph::real_clock::from_double(time);
        } catch (const std::exception& e) {
          ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " Invalid value of time: " << block.cacheObj.creationTime << dendl;
        }
        // 从目录头补齐实体标签及属主，无需读取正文。
        entry.meta.etag = block.cacheObj.etag;
        entry.meta.owner = block.cacheObj.user_id;
        entry.meta.owner_display_name = block.cacheObj.display_name;
        cache_results.objs.emplace_back(entry);
        start_j++;
      }

      // 本批消耗完剩余候选后终止，否则按批量扣减。
      if (remainder_size <= max) {
        remainder_size = 0;
      } else {
        remainder_size = remainder_size - max;
      }
    }
  } //d4n_write_cache_enabled = true

  /* Cache requests are indicated with the x-rgw-cache-request custom header during S3 ops so users can interact
   * only with the cache. If the object is found in the cache, the request succeeds. If it is only in the backend,
   * the request returns -ENOENT. */
  // 仅查缓存时不取后端页，关闭写缓存时这里直接返回空页。
  if (cache_request) {
    results = std::move(cache_results);
    return 0;
  }

  //Get objects from backend store
  // 普通列举必须取得后端页，失败时不会降级为只返回缓存。
  auto ret = next->list(dpp, params, max, store_results, y);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "D4NFilterBucket::" << __func__ << " next->list returned: " << ret << dendl;
    return ret;
  }

  //return store results if cache results is empty
  // 只有后端有对象时沿用其分页状态和前缀。
  if (cache_results.objs.empty() && !store_results.objs.empty()) {
    results = std::move(store_results);
    return 0;
  }

  //return cache results if store results is empty
  // 只有缓存有对象时保留缓存扫描产生的续列标记。
  if (store_results.objs.empty() && !cache_results.objs.empty()) {
    results = std::move(cache_results);
    return 0;
  }

  //if both lists are non-empty then merge them, as they are already sorted
  // 两侧都有对象时按名字归并，假设各自已排好序。
  if (!cache_results.objs.empty() && !store_results.objs.empty()) {
    std::vector<rgw_bucket_dir_entry> objs;
    objs.reserve(max);

    size_t i = 0, j = 0;
    int elementsAdded = 0;

    // Compare elements from both vectors and merge in sorted order
    // 每轮输出一个条目，输入游标只推进已消费的一侧或两侧。
    while (elementsAdded < max && i < cache_results.objs.size() && j < store_results.objs.size()) {
      std::string key_name_in_cache = cache_results.objs[i].key.name;
      std::string key_name_in_store = store_results.objs[j].key.name;
      ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " key_name_in_cache: " << key_name_in_cache << dendl;
      ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " key_name_in_store: " << key_name_in_store << dendl;
      std::string key_instance_in_cache = cache_results.objs[i].key.instance;
      std::string key_instance_in_store = store_results.objs[j].key.instance;
      // 同名优先返回缓存头，让待回写版本的元数据先出现。
      if (key_name_in_cache == key_name_in_store) {
        objs.push_back(cache_results.objs[i]);
        i++;
        //if list versions is not given or if instance values are different then skip the store result
        // 实际跳过后端项的条件是未列版本或实例相同，实例不同则留待后续输出。
        if (!params.list_versions ||  key_instance_in_cache == key_instance_in_store) {
          j++;
        }
      }
      // 名字不同时先取字典序较小的一侧。
      else if (key_name_in_cache < key_name_in_store) {
        objs.push_back(cache_results.objs[i]);
        i++;
      } else {
        objs.push_back(store_results.objs[j]);
        j++;
      }
      elementsAdded++;
    }

    // 后端耗尽后以剩余缓存项填满本页。
    while (elementsAdded < max && i < cache_results.objs.size()) {
      objs.push_back(cache_results.objs[i]);
      i++;
      elementsAdded++;
    }

    // 缓存耗尽后继续取后端项，仍受总名额限制。
    while (elementsAdded < max && j < store_results.objs.size()) {
      objs.push_back(store_results.objs[j]);
      j++;
      elementsAdded++;
    }

    //there are elements in cache_results
    // 这里比较的是最后下标，仅余一项时不置位，取前一项还要求游标已推进。
    if (i < (cache_results.objs.size() - 1)) {
      results.is_truncated = true;
      results.next_marker.name = cache_results.objs[(i - 1)].key.to_string();
    }

    //there are elements in store_results
    // 后端也满足条件时会覆盖先前根据缓存生成的标记。
    if (j < (store_results.objs.size() - 1)) {
      results.is_truncated = true;
      results.next_marker.name = store_results.objs[(j - 1)].key.to_string();
    }
    results.objs = std::move(objs);
  }

  // 仅当前缀表非空时才在下方合并两侧截断标志，纯对象归并可能丢失上游分页信息。
  if (!store_results.common_prefixes.empty()) {
    results.common_prefixes = std::move(store_results.common_prefixes);
    //results next_marker is not set at this point which means result.objs is empty
    // 未从对象归并取得续列位置时才参考两侧的截断状态。
    if (results.next_marker.empty()) {
      results.is_truncated = store_results.is_truncated | cache_results.is_truncated;
      if (store_results.is_truncated && cache_results.is_truncated) {
        // 两侧都有后续页时选较小的标记，单侧截断则取该侧。
        if (cache_results.next_marker <= store_results.next_marker) {
          results.next_marker = std::move(cache_results.next_marker);
        } else {
          results.next_marker = std::move(store_results.next_marker);
        }
      } else if (store_results.is_truncated && !cache_results.is_truncated) {
        results.next_marker = std::move(store_results.next_marker);
      } else if (!store_results.is_truncated && cache_results.is_truncated) {
        results.next_marker = std::move(cache_results.next_marker);
      }
    }
  }

  return 0;
}

// 删桶每页最多请求一千个列表条目。
constexpr int OBJECT_LIST_VAL = 1000;
// Redis 删除队列按命令数分批，正文块也占用名额。
constexpr int PIPELINE_MAX = 10000;
// 先清缓存目录再请求下层删桶，后续失败不会撤销已删的批次。
int D4NFilterBucket::remove(const DoutPrefixProvider* dpp,
			    bool delete_children,
			    optional_yield y)
{
  ListParams params;
  // 连历史实例一起检查，避免只看最新名字就判空。
  params.list_versions = true;
  ListResults results;
  int ret;

  // 要求本桶列举时将头记录留下，供后续检查脏状态。
  return_blocks = true; 
  auto blockDir = this->filter->get_block_dir();
  auto objDir = this->filter->get_obj_dir();
  std::vector<rgw::d4n::CacheBlock> blocks; 
  std::vector<rgw::d4n::CacheObj> objects; 

  // 逐页累积待删块和对象，两个队列分别控制批量。
  do {
    results.objs.clear();

    // 复用合并列举路径，失败时不再处理下一批。
    ret = list(dpp, params, OBJECT_LIST_VAL, results, y);
    if (ret < 0) {
      return ret;
    }

    // 未允许递归删除就不能移除含子项的桶。
    if (!results.objs.empty() && !delete_children) {
      ldpp_dout(dpp, 10) << "ERROR: could not remove non-empty bucket " << this->get_name() << dendl;
      return -ENOTEMPTY;
    }

    // 每项可能产生两个头键和多个正文键，先给这一批腾出空间。
    for (const auto& obj : results.objs) { 
      if (((PIPELINE_MAX - blocks.size()) <= OBJECT_LIST_VAL) || (blocks.size() > (PIPELINE_MAX - 1000))) { 
	    // 比较先于赋值，删除失败时这里返回的是整数一，原负错误码已丢失。
	    if ((ret = blockDir->del(dpp, blocks, y) < 0)) {
	      ldpp_dout(dpp, 10) << "D4NFilterBucket::" << __func__ << "(): Failed to delete cached object in block directory, ret=" << ret << dendl;
	      return ret;
	    }
	    blocks.clear();
      }

      // Handle head objects
      // 用列表键恢复对象句柄，以取得实例和正文 OID。
      std::unique_ptr<rgw::sal::Object> c_obj = this->get_object(obj.key);
      ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): handling object=" << obj.key << dendl;

      rgw::d4n::CacheObj object = rgw::d4n::CacheObj{
        .objName = c_obj->get_name(),
        .bucketName = this->get_bucket_id(),
      };

      // 零偏移零长度表示头，先排入无实例的名字。
      rgw::d4n::CacheBlock block = rgw::d4n::CacheBlock{
        .cacheObj = object,
        .blockID = 0,
        .size = 0,
      };
      
      // 块队列删除头哈希，对象队列删除版本集合。
      blocks.push_back(block);
      objects.push_back(object);

      std::string oid_version;
      // 未指定实例时还要构造 null 别名。
      if (c_obj->have_instance()) {
        oid_version = c_obj->get_instance();
      } else {
        oid_version = "null";
      }
      off_t lst = obj.meta.size;
      ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): Obj size=" << lst << dendl;
      block.cacheObj.objName = "_:" + oid_version + "_" + block.cacheObj.objName;
      // 用列举阶段保存的实例头查找实际缓存版本。
      auto it = dir_blocks.find(block.cacheObj.objName);
      if (it != dir_blocks.end() && it->second.cacheObj.dirty) {
	    // 使待回写对象失效，策略无法标记时停止删桶。
	    if (!this->filter->get_policy_driver()->get_cache_policy()->invalidate_dirty_object(dpp, get_cache_block_prefix(c_obj.get(), it->second.version))) {
	      ldpp_dout(dpp, 10) << "D4NFilterBucket::" << __func__ << "(): Failed to invalidate obj=" << c_obj->get_name() << " in cache" << dendl;
	      return -EINVAL;
	    }
      /* For clean objects in the cache, inline deletes are avoided in favor of lazy deletes that occur through
       * later eviction calls. */
      } else {
        ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): Listing retrieved from backend for object " << c_obj->get_name() << dendl;
      }

      // Handle versioned head objects
      ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): versioned oid: " << block.cacheObj.objName << dendl;
      // 将带实例的头与此前的无实例头一起删除。
      blocks.push_back(block);

      // Handle data blocks
      ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): Object size=" << lst << dendl;
      off_t fst = 0;
      // 从零起按字节切分，单个大对象也可能触发多批删除。
      do {
        /* The addition of data blocks to the blocks structure may push its size over PIPELINE_MAX, so
	     * pipelined calls must also made during this loop. */
	    if (((PIPELINE_MAX - blocks.size()) <= OBJECT_LIST_VAL) || (blocks.size() > (PIPELINE_MAX - 1000))) { 
	      // 这里同样将负值比较结果赋给返回码。
	      if ((ret = blockDir->del(dpp, blocks, y) < 0)) {
	        ldpp_dout(dpp, 10) << "D4NFilterBucket::" << __func__ << "(): Failed to delete cached object in block directory, ret=" << ret << dendl;
	        return ret;
	      }
	      blocks.clear();
	    }

        ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): handling object=" << obj.key << dendl;
        rgw::d4n::CacheBlock data_block;
        // 空对象只需清理头，末块以对象大小为排他上界。
        if (fst >= lst) {
          break;
        }
        off_t cur_size = std::min<off_t>(fst + dpp->get_cct()->_conf->rgw_max_chunk_size, lst);
        off_t cur_len = cur_size - fst;
        // 正文目录按桶 ID、OID、起点和实际块长定位。
        data_block.cacheObj.bucketName = this->get_bucket_id();
        data_block.cacheObj.objName = c_obj->get_oid();
        ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): data_block=" << data_block.cacheObj.objName << dendl;
        data_block.size = cur_len;
        data_block.blockID = fst;

        // 下一轮从本块末尾继续，已排入的键跨对象累计。
        fst += cur_len;
        blocks.push_back(data_block);

      } while (fst < lst); // end - do
    }

    /* Use pipelining for batches of ~10k commands since that is the max suggested
     * in redis docs */
    // 页末分别检查两个队列，给下一页预留容量。
    if (((PIPELINE_MAX - blocks.size()) <= OBJECT_LIST_VAL) || (blocks.size() > (PIPELINE_MAX - 1000))) { 
      // 此处返回比较结果，和下面保留原错误码的对象目录删除不同。
      if ((ret = blockDir->del(dpp, blocks, y) < 0)) {
        ldpp_dout(dpp, 10) << "D4NFilterBucket::" << __func__ << "(): Failed to delete cached object in block directory, ret=" << ret << dendl;
        return ret;
      }
      blocks.clear();
    }
    if ((PIPELINE_MAX - objects.size()) <= OBJECT_LIST_VAL) {
      // 对象版本集合删除成功后才清空待删队列。
      if ((ret = objDir->del(dpp, objects, y)) < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterBucket::" << __func__ << "(): Failed to delete bucket in bucket directory, ret=" << ret << dendl;
        return ret;
      }
      objects.clear();
    }
  // 是否继续由截断标志决定，这里没有显式把返回标记写回参数。
  } while (results.is_truncated);

  // One more delete to clean up remaining blocks if present
  // 末页不足一批的头和正文目录也要清除。
  if (blocks.size()) {
    if ((ret = blockDir->del(dpp, blocks, y) < 0)) {
      ldpp_dout(dpp, 10) << "D4NFilterBucket::" << __func__ << "(): Failed to delete cached object in block directory, ret=" << ret << dendl;
      return ret;
    }
  }
  // 再清除剩余的对象版本集合。
  if (objects.size()) {
    if ((ret = objDir->del(dpp, objects, y)) < 0) {
      ldpp_dout(dpp, 10) << "D4NFilterBucket::" << __func__ << "(): Failed to delete bucket in bucket directory, ret=" << ret << dendl;
      return ret;
    }
  }
  // 最后删除桶名字集合，已不存在视为清理完成。
  if ((ret = this->filter->get_bucket_dir()->del(dpp, this->get_bucket_id(), y)) < 0 && (ret != -ENOENT)) {
    ldpp_dout(dpp, 10) << "D4NFilterBucket::" << __func__ << "(): Failed to delete bucket in bucket directory, ret=" << ret << dendl;
    return ret;
  }

  ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): calling next->remove" << dendl;
  // 后端负责实际删桶和子项处理，此前缓存目录已被修改。
  return next->remove(dpp, delete_children, y);
}

// 缓存目录能直接证明非空，缺少该键还需查下层。
int D4NFilterBucket::check_empty(const DoutPrefixProvider* dpp, optional_yield y)
{
  // if the bucket exists in the bucket directory, then there are objects in the local cache
  int ret;
  // 查询错误不能当作桶为空。
  if ((ret = this->filter->get_bucket_dir()->exist_key(dpp, this->get_bucket_id(), y)) < 0) {
    ldpp_dout(dpp, 10) << "D4NFilterBucket::" << __func__ << "(): Failed to retrieve bucket in bucket directory, ret=" << ret << dendl;
    return ret;
  } if (ret == 0) {
    ldpp_dout(dpp, 20) << "D4NFilterBucket::" << __func__ << "(): calling next->check_empty" << dendl;
    // 缓存未列出名字时，由后端判断是否还有子项。
    return next->check_empty(dpp, y);
  } else {
    // 桶目录键存在即拒绝按空桶处理。
    return -ENOTEMPTY;
  }
}

// 包装下层分段会话，让合并完成时能访问本桶的缓存驱动。
std::unique_ptr<MultipartUpload> D4NFilterBucket::get_multipart_upload(
				  const std::string& oid,
				  std::optional<std::string> upload_id,
				  ACLOwner owner, ceph::real_time mtime)
{
  std::unique_ptr<MultipartUpload> nmu =
    // 上传标识、所有者和时间原样传给下层。
    next->get_multipart_upload(oid, upload_id, owner, mtime);

  return std::make_unique<D4NFilterMultipartUpload>(std::move(nmu), this, this->filter);
}

// 先验证复制源，再选择下层复制或通过读回调生成目标缓存块。
int D4NFilterObject::copy_object(const ACLOwner& owner,
                              const rgw_user& remote_user,
                              req_info* info,
                              const rgw_zone_id& source_zone,
                              rgw::sal::Object* dest_object,
                              rgw::sal::Bucket* dest_bucket,
                              rgw::sal::Bucket* src_bucket,
                              const rgw_placement_rule& dest_placement,
                              ceph::real_time* src_mtime,
                              ceph::real_time* mtime,
                              const ceph::real_time* mod_ptr,
                              const ceph::real_time* unmod_ptr,
                              bool high_precision_time,
                              const char* if_match,
                              const char* if_nomatch,
                              const char* dest_if_match,
                              const char* dest_if_nomatch,
                              AttrsMod attrs_mod,
                              bool copy_if_newer,
                              Attrs& attrs,
                              RGWObjCategory category,
                              uint64_t olh_epoch,
                              boost::optional<ceph::real_time> delete_at,
                              std::string* version_id,
                              std::string* tag,
                              std::string* etag,
                              void (*progress_cb)(off_t, void *),
                              void* progress_data,
                              rgw::sal::DataProcessorFactory* dp_factory,
                              const DoutPrefixProvider* dpp,
                              optional_yield y)
{
  bool write_to_cache = g_conf()->d4n_writecache_enabled;
  // XXX: destination conditionals are not checked against the write cache yet
  // 写缓存不能核验目标条件，即使稍后可能走分段路径也在此拒绝。
  if (write_to_cache && (dest_if_match || dest_if_nomatch)) {
    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): destination If-Match/If-None-Match not supported with write cache enabled" << dendl;
    return -ERR_NOT_IMPLEMENTED;
  }
  bool dirty{false};
  // 复用读取准备阶段检查源的时间和实体标签条件。
  std::unique_ptr<rgw::sal::Object::ReadOp> read_op(this->get_read_op());
  read_op->params.mod_ptr = mod_ptr;
  read_op->params.unmod_ptr = unmod_ptr;
  read_op->params.high_precision_time = high_precision_time;
  read_op->params.if_match = if_match;
  read_op->params.if_nomatch = if_nomatch;
  // 源校验失败时尚未开始复制目标。
  if (auto ret = read_op->prepare(y, dpp); ret < 0) {
    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): prepare method failed with ret: " << ret << dendl;
    // 未修改在这里改为未取负号的前置条件错误常量。
    if (ret == -ERR_NOT_MODIFIED) {
      ret = ERR_PRECONDITION_FAILED;
    }
    return ret;
  }

  ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): is_multipart: " << is_multipart() << dendl;
  //for multipart objects or for read only cache, write to backend store
  // 分段对象必须走下层，关闭写缓存时也由下层完成复制。
  if (is_multipart() || !write_to_cache) {
    write_to_cache = false;
    // 解包两端桶和目标对象，传递放置、条件、进度和数据处理工厂。
    auto ret = next->copy_object(owner, remote_user, info, source_zone,
                           nextObject(dest_object),
                           nextBucket(dest_bucket),
                           nextBucket(src_bucket),
                           dest_placement, src_mtime, mtime,
                           mod_ptr, unmod_ptr, high_precision_time, if_match,
                           if_nomatch, dest_if_match, dest_if_nomatch,
                           attrs_mod, copy_if_newer, attrs,
                           category, olh_epoch, delete_at, version_id, tag,
                           etag, progress_cb, progress_data, dp_factory, dpp, y);
    // 下层失败时不建立目标缓存头。
    if (ret < 0) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): next->copy_object failed with ret: " << ret << dendl;
      return ret;
    }
  // 缓存内复制只搬运已有字节，要求加解密转换时拒绝执行。
  } else if (dp_factory && dp_factory->need_crypt()) {
    // the write cache copies the bytes as they are, so it cannot decrypt or encrypt them
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__
        << "(): the write cache cannot decrypt or encrypt object data" << dendl;
    return -ERR_NOT_IMPLEMENTED;
  }

  // 保存借用的目标句柄，缓存命中与回源两条读路径都用它识别复制。
  this->dest_object = dest_object;
  this->dest_bucket = dest_bucket;
  D4NFilterObject* d4n_dest_object = dynamic_cast<D4NFilterObject*>(dest_object);

  rgw::sal::Attrs baseAttrs;
  //ATTRSMOD_NONE - the attributes of the source object will be copied without modifications, attrs parameter is ignored
  // 从源属性开始时须去掉原实例，避免将源版本当成目标版本。
  if (attrs_mod == rgw::sal::ATTRSMOD_NONE) {
    baseAttrs = this->get_attrs();
    baseAttrs.erase(RGW_CACHE_ATTR_VERSION_ID); //delete source version id
    // 仅在调用者提供目标版本指针时填回版本属性。
    if (version_id) {
      bufferlist bl_val;
      bl_val.append(*version_id);
      baseAttrs[RGW_CACHE_ATTR_VERSION_ID] = std::move(bl_val); //populate destination version id
    }
    // 即便沿用源属性，传入的标签仍可覆盖源标签。
    auto titer = attrs.find(RGW_ATTR_TAGS);
    if (titer != attrs.end()) {
      baseAttrs[RGW_ATTR_TAGS] = titer->second;
    }
  }

  //ATTRSMOD_MERGE - any conflicting meta keys on the source object's attributes are overwritten by values contained in attrs parameter.
  // 此分支进入时未执行上面的源属性复制，合并基表初始为空。
  if (attrs_mod == rgw::sal::ATTRSMOD_MERGE) { /* Merge */
    rgw::sal::Attrs::iterator iter;

    // 逐个覆盖已有键或插入新键。
    for (const auto& pair : attrs) {
      iter = baseAttrs.find(pair.first);

      if (iter != baseAttrs.end()) {
        iter->second = pair.second;
      } else {
        baseAttrs.insert({pair.first, pair.second});
      }
    }
  } else if (attrs_mod == rgw::sal::ATTRSMOD_REPLACE) { /* Replace */
    //ATTRSMOD_REPLACE - new object will have the attributes provided by attrs parameter, source object attributes are not copied;
    // 替换模式直接采用传入属性集。
    baseAttrs.insert(attrs.begin(), attrs.end());
  }


  time_t creationTime = -1;
  std::string dest_version;
  // 写缓存分支先给目标选版本，才能让读回调生成稳定的块键。
  if (write_to_cache) {
    dirty = true;
    if (!dest_object->have_instance()) {
      // 暂停版本控制时用 null，其他无实例目标生成随机版本。
      if (dest_object->get_bucket()->versioned() && !dest_object->get_bucket()->versioning_enabled()) { //if versioning is suspended
        dest_version = "null";
      } else {
        char buf[OBJ_INSTANCE_LEN + 1];
        gen_rand_alphanumeric_no_underscore(dpp->get_cct(), buf, OBJ_INSTANCE_LEN);
        dest_version = buf; //version for non-versioned objects, using gen_rand_alphanumeric_no_underscore for the time being
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): generating version: " << version << dendl;
      }
    } else {
      // 已指定实例时直接将它作为目标缓存版本。
      dest_version = dest_object->get_instance();
    }
    d4n_dest_object->set_object_version(dest_version);
    // 读取整个源对象的闭区间，空客户端回调表示内容只用于复制。
    if (auto ret = read_op->iterate(dpp, 0, (this->get_size() - 1), nullptr, y); ret < 0) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): iterate method failed with ret: " << ret << dendl;
      return ret;
    }

    ceph::real_time dest_mtime;
    // 复用非零目标时间，传入零值时还要把当前时间回填给调用方。
    if (mtime) {
      if (real_clock::is_zero(*mtime)) {
        *mtime = real_clock::now();
      }
      dest_mtime = *mtime;
    } else {
      dest_mtime = real_clock::now();
    }
    // 回写队列的创建时间取目标修改时间，存入整秒变量。
    creationTime = ceph::real_clock::to_double(dest_mtime);
    dest_object->set_mtime(dest_mtime);
    // 分别保留正文长度和计费长度，随后编码脏头属性。
    dest_object->set_obj_size(this->get_size());
    dest_object->set_accounted_size(this->get_accounted_size());
    ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " size is: " << dest_object->get_size() << dendl;
    // 从目标状态补齐回写所需的缓存属性。
    d4n_dest_object->set_attrs_from_obj_state(dpp, y, baseAttrs, dirty);
  } else {
    // 下层复制已完成，保留原属性副本供版本计算。
    auto o_attrs = baseAttrs; 
    // 重取目标状态和属性，状态加载的返回码未单独检查。
    dest_object->load_obj_state(dpp, y);
    baseAttrs = dest_object->get_attrs();
    d4n_dest_object->set_attrs_from_obj_state(dpp, y, baseAttrs, dirty);
    // 版本计算使用重载前保存的属性副本，空版本只记录日志。
    d4n_dest_object->calculate_version(dpp, y, dest_version, o_attrs);
    if (dest_version.empty()) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): version could not be calculated." << dendl;
    }
  }
  bufferlist bl_val;
  // 目标头继承源的分段标记，并使用传入的实体标签和访问策略。
  bl_val.append(std::to_string(this->is_multipart()));
  baseAttrs[RGW_CACHE_ATTR_MULTIPART] = std::move(bl_val);
  bl_val.append(*etag);
  baseAttrs[RGW_ATTR_ETAG] = std::move(bl_val);
  baseAttrs[RGW_ATTR_ACL] = std::move(attrs[RGW_ATTR_ACL]);

  bufferlist bl_data;
  dest_version = d4n_dest_object->get_object_version();

  //same as key, as there is no len or offset attached to head oid in cache
  // 目标头键不带偏移和长度，正文已由复制路径处理。
  std::string key = get_cache_block_prefix(dest_object, dest_version);
  // 这里传给淘汰策略的是属性项数。
  auto ret = driver->get_policy_driver()->get_cache_policy()->eviction(dpp, baseAttrs.size(), y);
  if (ret == 0) {
    // 用零字节内容承载头属性，随后从局部表移除缓存字段。
    ret = driver->get_cache_driver()->put(dpp, key, bl_data, 0, baseAttrs, y);
    baseAttrs.erase(RGW_CACHE_ATTR_MTIME);
    baseAttrs.erase(RGW_CACHE_ATTR_OBJECT_SIZE);
    baseAttrs.erase(RGW_CACHE_ATTR_ACCOUNTED_SIZE);
    baseAttrs.erase(RGW_CACHE_ATTR_EPOCH);
    baseAttrs.erase(RGW_CACHE_ATTR_MULTIPART);
    baseAttrs.erase(RGW_CACHE_ATTR_OBJECT_NS);
    baseAttrs.erase(RGW_CACHE_ATTR_BUCKET_NAME);
    baseAttrs.erase(RGW_CACHE_ATTR_DIRTY);
    if (ret == 0) {
      ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " version stored in update method is: " << dest_version << dendl;
      bufferlist bl;
      // 本地头写入成功才把目标版本登记到策略。
      driver->get_policy_driver()->get_cache_policy()->update(dpp, key, 0, bl.length(), dest_version, dirty, rgw::d4n::RefCount::NOOP, y);
      d4n_dest_object->set_object_version(dest_version);
      // 最新头目录更新失败会直接返回，已写的目标块仍保留。
      ret = d4n_dest_object->set_head_obj_dir_entry(dpp, nullptr, y, true, dirty);
      if (ret < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for head object with ret: " << ret << dendl;
        return ret;
      }
      if (dirty) {
        // 只有缓存内复制才需把目标交给后台回写。
        driver->get_policy_driver()->get_cache_policy()->update_dirty_object(dpp, key, dest_version, false, this->get_size(), creationTime, std::get<rgw_user>(dest_object->get_bucket()->get_owner()), *etag, dest_object->get_bucket()->get_name(), dest_object->get_bucket()->get_bucket_id(), dest_object->get_key(), rgw::d4n::RefCount::NOOP, y);
      }
    }
  }

  // 此路径没有向上传递头部腾挪空间或本地写入的失败。
  return 0;
}

// 选择状态来源，普通查询要保留调用方原先是否指定实例的语义。
int D4NFilterObject::load_obj_state(const DoutPrefixProvider *dpp, optional_yield y,
                             bool follow_olh)
{
  // 写后刷新可绕过旧头，缓存专用请求此时不能访问后端。
  if (load_from_store) {
    if (cache_request) {
      return -ENOENT;
    }
    // 把是否跟随逻辑头的选择交还给下层。
    return next->load_obj_state(dpp, y, follow_olh);
  }
  bool has_instance = false;
  // 在恢复属性可能改变实例之前记录请求是否已指定版本。
  if (!this->get_instance().empty()) {
    has_instance = true;
  }
  // 该辅助函数以一表示命中，以零表示缺失，还可能返回负值。
  int ret = get_obj_attrs_from_cache(dpp, y);
  // 这里按非零判断，删除标记返回的负值也会进入成功路径。
  if (ret) {
    /* clearing instance if not present in object before
       calling get_obj_attrs_from_cache as it incorrectly
       causes delete obj to be invoked for an instance
       even though a simple delete request has been issued
       (after load_obj_state is invoked) */
    // 原请求未指定实例时清掉恢复出的实例，以免普通删除变成删除指定版本。
    if (!has_instance) {
      this->clear_instance();
    }
    return 0;
  }
  // 缓存未命中且禁止回源时返回不存在。
  if (cache_request) {
    return -ENOENT;
  }
  // 普通未命中由下层解析对象状态。
  return next->load_obj_state(dpp, y, follow_olh);
}

// 批量更新头属性，缓存键失效时按请求类型决定是否回源。
int D4NFilterObject::set_obj_attrs(const DoutPrefixProvider* dpp, Attrs* setattrs,
                            Attrs* delattrs, optional_yield y, uint32_t flags)
{
  rgw::sal::Attrs attrs;
  std::string head_oid_in_cache;
  rgw::d4n::CacheBlock block;
  bool found_in_cache = false;
  // 先取得目录指向的本地头键，之后每次修改还须重新取得引用。
  if (check_head_exists_in_cache_get_oid(dpp, head_oid_in_cache, attrs, block, y)) {
    found_in_cache = true;
    // 允许只传删除集合，此时跳过新增属性阶段。
    if (setattrs != nullptr) {
      /* Ensure setattrs and delattrs do not overlap */
      if (delattrs != nullptr) {
        // 遍历待删集合时按完整键值对查重，擦除当前元素会使其迭代器失效。
        for (const auto& attr : *delattrs) {
          if (std::find(setattrs->begin(), setattrs->end(), attr) != setattrs->end()) {
            delattrs->erase(std::find(delattrs->begin(), delattrs->end(), attr));
          }
        }
      }
      //if set_obj_attrs() can be called to update existing attrs, then update_attrs() need to be called
      // 策略在锁内查键并加引用，防止查询后已淘汰的头被当作命中。
      if (this->driver->get_policy_driver()->get_cache_policy()->update_refcount_if_key_exists(dpp, head_oid_in_cache, rgw::d4n::RefCount::INCR, y)) {
        // 在持有引用期间写入属性，策略锁不跨越 SSD 调用。
        auto ret = driver->get_cache_driver()->set_attrs(dpp, head_oid_in_cache, *setattrs, y);
        // 先归还引用再检查写入错误，失败也不能遗留占用。
        this->driver->get_policy_driver()->get_cache_policy()->update_refcount_if_key_exists(dpp, head_oid_in_cache, rgw::d4n::RefCount::DECR, y);
        if (ret < 0) {
          ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): CacheDriver set_attrs method failed with ret: " << ret << dendl;
          return ret;
        }
      } else {
        // 加引用失败说明头已不可用，保留后端补做的路径。
        found_in_cache = false;
      }
    } //if setattrs != nullptr

    if (delattrs != nullptr) {
      Attrs::iterator attr;
      // 删除前对照当前对象属性表筛选待删项。
      Attrs currentattrs = this->get_attrs();

      /* Ensure all delAttrs exist */
      for (const auto& attr : *delattrs) {
        // 此处也比较完整键值对，并在遍历期间修改传入集合。
        if (std::find(currentattrs.begin(), currentattrs.end(), attr) == currentattrs.end()) {
          delattrs->erase(std::find(delattrs->begin(), delattrs->end(), attr));
        }
      }
      // 前一次设置已经释放引用，删除前需重新确认头仍存在。
      if (this->driver->get_policy_driver()->get_cache_policy()->update_refcount_if_key_exists(dpp, head_oid_in_cache, rgw::d4n::RefCount::INCR, y)) {
        // 仅删除筛选后留下的属性，错误不会撤销此前的设置。
        auto ret = driver->get_cache_driver()->delete_attrs(dpp, head_oid_in_cache, *delattrs, y);
        // 删除完成后先释放头引用，再决定是否报告错误。
        this->driver->get_policy_driver()->get_cache_policy()->update_refcount_if_key_exists(dpp, head_oid_in_cache, rgw::d4n::RefCount::DECR, y);
        if (ret < 0) {
          ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): CacheDriver delete_attrs method failed with ret: " << ret << dendl;
          return ret;
        }
      } else {
        found_in_cache = false;
      }
    } //if delattrs != nullptr
  } else {
    // 删除标记遮蔽旧内容，不能继续修改下层同名对象。
    if (block.deleteMarker) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): object " << this->get_name() << " does not exist." << dendl;
      return -ENOENT;
    }
  }

  // 未取得本地头或操作间失去引用时才走此分支。
  if (!found_in_cache) {
    // 缓存专用请求禁止把改动转交后端。
    if (cache_request) {
      return -ENOENT;
    }
    // 下层接收经过筛选的集合及原操作标志。
    auto ret = next->set_obj_attrs(dpp, setattrs, delattrs, y, flags);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): set_obj_attrs method of backend store failed with ret: " << ret << dendl;
      return ret;
    }
  }
  return 0;
}

// 将头属性还原到对象句柄，用返回值区分命中、缺失和删除标记。
int D4NFilterObject::get_obj_attrs_from_cache(const DoutPrefixProvider* dpp, optional_yield y)
{
  //if attrs have already been set due to a previous call, do not read again.
  // 同一对象已回填过属性时无需再次访问目录。
  if (attrs_read_from_cache) {
    return true;
  }

  std::string head_oid_in_cache;
  rgw::sal::Attrs attrs;
  rgw::d4n::CacheBlock block;
  // 同时取得目录头和 SSD 属性，删除标记可通过输出块单独识别。
  bool found_in_cache = check_head_exists_in_cache_get_oid(dpp, head_oid_in_cache, attrs, block, y);

  // 删除标记必须阻止调用者回源读到旧版本。
  if (block.deleteMarker) {
    return -ENOENT;
  } else if (found_in_cache) {
    /* Set metadata locally */

    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): obj is: " << this->get_obj().key.name << dendl;
    std::string instance;
    // 只解析有内容的内部字段，其余属性留给对象属性表。
    for (auto& attr : attrs) {
      if (attr.second.length() > 0) {
        if (attr.first == RGW_CACHE_ATTR_MTIME) {
          ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): setting mtime." << dendl;
          // 修改时间按十进制秒解析，转换回网关时钟。
          auto mtime = ceph::real_clock::from_double(std::stod(attr.second.to_str()));
          this->set_mtime(mtime);
        } else if (attr.first == RGW_CACHE_ATTR_OBJECT_SIZE) {
          // 正文字节数用于读范围和块边界。
          auto size = std::stoull(attr.second.to_str());
          ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): setting object_size to: " << size << dendl;
          this->set_obj_size(size);
        } else if (attr.first == RGW_CACHE_ATTR_ACCOUNTED_SIZE) {
          // 计费字节数独立恢复，可能与实际存储长度不同。
          auto accounted_size = std::stoull(attr.second.to_str());
          this->set_accounted_size(accounted_size);
        } else if (attr.first == RGW_CACHE_ATTR_EPOCH) {
          ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): setting epoch." << dendl;
          // 恢复对象状态中的 epoch，另由实例字段表示版本号。
          auto epoch = std::stoull(attr.second.to_str());
          this->set_epoch(epoch);
        } else if (attr.first == RGW_CACHE_ATTR_VERSION_ID) {
          // 暂存对外实例，等其他状态写完再设置。
          instance = attr.second.to_str();
          ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): setting version_id to: " << instance << dendl;
        } else if (attr.first == RGW_CACHE_ATTR_SOURC_ZONE) {
          ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): setting source zone id." << dendl;
          // 来源区域使用短整数标识。
          auto short_zone_id = static_cast<uint32_t>(std::stoul(attr.second.to_str()));
          this->set_short_zone_id(short_zone_id);
        } else if (attr.first == RGW_CACHE_ATTR_MULTIPART) {
          std::string multipart = attr.second.to_str();
          // 只有字符串一表示分段对象，读取准备据此选择分段路径。
          this->multipart = (multipart == "1") ? true : false;
          ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): is_multipart: " << this->multipart << " multipart: " << multipart << dendl;
        } else {
          ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): Unexpected attribute; not locally set, attr name: " << attr.first << dendl;
        }
      }//end-if
    }//end-for
    // 缺失实例时保留原键，避免用空串覆盖请求版本。
    if (!instance.empty()) {
      this->set_instance(instance); //set this only after setting object state else it won't take effect
    }
    // 已转成对象状态的这些字段不再作为普通属性传递。
    attrs.erase(RGW_CACHE_ATTR_MTIME);
    attrs.erase(RGW_CACHE_ATTR_OBJECT_SIZE);
    attrs.erase(RGW_CACHE_ATTR_ACCOUNTED_SIZE);
    attrs.erase(RGW_CACHE_ATTR_EPOCH);
    attrs.erase(RGW_CACHE_ATTR_MULTIPART);
    attrs.erase(RGW_CACHE_ATTR_OBJECT_NS);
    attrs.erase(RGW_CACHE_ATTR_BUCKET_NAME);
    /* Set attributes locally */
    // 将剩余属性装入句柄，失败只记录日志。
    auto ret = this->set_attrs(attrs);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): D4NFilterObject set_attrs method failed." << dendl;
    }
    // 此标志按头命中设置，不依赖上一步的返回码。
    attrs_read_from_cache = true;
  } // if found_in_cache = true

  return found_in_cache;
}

// 为带加密模式的对象生成按缓存块划分的长度表。
int D4NFilterObject::set_attr_crypt_parts(const DoutPrefixProvider* dpp, optional_yield y, rgw::sal::Attrs& attrs)
{
  // 无加密模式时保持原属性表不变。
  if (attrs.count(RGW_ATTR_CRYPT_MODE)) {
    std::vector<uint64_t> parts_len;
    uint64_t obj_size = this->get_size();
    uint64_t obj_max_chunk_size = dpp->get_cct()->_conf->rgw_max_chunk_size;
    // 按最大块字节数向上取整，空对象得到空表。
    uint64_t num_parts = (obj_size%obj_max_chunk_size) == 0 ? obj_size/obj_max_chunk_size : (obj_size/obj_max_chunk_size) + 1;
    uint64_t remainder_size = obj_size;
    // 每轮从剩余总量扣除一块，最后一块也可能恰好满块。
    for (uint64_t part = 0; part < num_parts; part++) {
      uint64_t part_len;
      if (part == (num_parts - 1)) { //last part
        part_len = remainder_size;
      } else {
        part_len = obj_max_chunk_size;
      }
      ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): part_num: " << part << " part_len: " << part_len << dendl;
      parts_len.emplace_back(part_len);
      remainder_size -= part_len;
    }

    bufferlist parts_bl;
    // 使用二进制编码保存长度向量，区别于头中的十进制状态字段。
    ceph::encode(parts_len, parts_bl);
    attrs[RGW_ATTR_CRYPT_PARTS] = std::move(parts_bl);
  }
  return 0;
}

// 把 SAL 对象状态转为本地头的扩展属性，供命中时反向恢复。
void D4NFilterObject::set_attrs_from_obj_state(const DoutPrefixProvider* dpp, optional_yield y, rgw::sal::Attrs& attrs, bool dirty)
{
  bufferlist bl_val;
  // 正文长度按字节存为十进制字符串。
  bl_val.append(std::to_string(this->get_size()));
  attrs[RGW_CACHE_ATTR_OBJECT_SIZE] = std::move(bl_val);

  // 保存对象 epoch，后续恢复时无需访问后端。
  bl_val.append(std::to_string(this->get_epoch()));
  attrs[RGW_CACHE_ATTR_EPOCH] = std::move(bl_val);

  // 将网关时钟转换为含小数的秒值。
  bl_val.append(std::to_string(ceph::real_clock::to_double(this->get_mtime())));
  attrs[RGW_CACHE_ATTR_MTIME] = std::move(bl_val);

  // 仅显式实例会写入版本属性，缓存随机版本另在键中。
  if(this->have_instance()) {
    bl_val.append(this->get_instance());
    attrs[RGW_CACHE_ATTR_VERSION_ID] = std::move(bl_val);
  }

  // 区域短标识和计费大小分别编码。
  bl_val.append(std::to_string(this->get_short_zone_id()));
  attrs[RGW_CACHE_ATTR_SOURC_ZONE] = std::move(bl_val);

  bl_val.append(std::to_string(this->get_accounted_size()));
  attrs[RGW_CACHE_ATTR_ACCOUNTED_SIZE] = std::move(bl_val); // will this get updated?

  // 保存对象命名空间和逻辑桶名，缓存键本身使用桶 ID。
  bl_val.append(this->get_key().ns);
  attrs[RGW_CACHE_ATTR_OBJECT_NS] = std::move(bl_val);

  bl_val.append(this->get_bucket()->get_name());
  attrs[RGW_CACHE_ATTR_BUCKET_NAME] = std::move(bl_val);
  
  // 只对待回写头补写脏标志，传假不会主动擦除旧值。
  if (dirty) {
    bl_val.append("1"); // only set xattr if dirty
    attrs[RGW_CACHE_ATTR_DIRTY] = std::move(bl_val);
  }

  return;
}

// 决定正文和头共用的缓存版本，并同步到当前句柄。
int D4NFilterObject::calculate_version(const DoutPrefixProvider* dpp, optional_yield y, std::string& version, rgw::sal::Attrs& attrs)
{
  //versioned objects have instance set to versionId, and get_oid() returns oid containing instance, hence using id tag as version for non versioned objects only
  ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): object name: " << this->get_name() << " instance: " << this->have_instance() << dendl;
  // 无实例且调用者未给版本时才从对象标识标签取值。
  if (! this->have_instance() && version.empty()) {
    bufferlist bl = attrs[RGW_ATTR_ID_TAG];
    // 标签缺失或为空不会导致此函数报错。
    if (bl.length()) {
      version = bl.c_str();
      if (!version.empty()) {
	ldpp_dout(dpp, 20) << __func__ << " id tag version is: " << version << dendl;
      }
    }
  }
  // 显式实例优先于传入的版本字符串。
  if (this->have_instance()) {
    version = this->get_instance();
  }

  // 即使版本为空也写回对象，调用者需要自行判断空值。
  this->set_object_version(version);

  return 0;
}

/* This method creates a delete marker for dirty objects:
1. creates a head block entry in cache driver - so that data can be restored from this when rgw goes down
2. calls set_head_obj_dir_entry to set block entries for a delete marker */
// 用新脏头遮蔽旧版本，并把删除标记作为独立回写任务。
int D4NFilterObject::create_delete_marker(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 先标记当前句柄，写目录时据此区分普通零字节对象。
  this->delete_marker = true;
  char buf[OBJ_INSTANCE_LEN + 1];
  // 生成独立缓存版本，避免覆盖旧头内容。
  gen_rand_alphanumeric_no_underscore(dpp->get_cct(), buf, OBJ_INSTANCE_LEN);
  this->version = buf;
  ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): generating delete marker: " << version << dendl;
  // 暂停版本控制时对外实例仍为 null，内部键继续用随机版本。
  if (this->get_bucket()->versioned() && !this->get_bucket()->versioning_enabled()) { //if versioning is suspended
    this->set_instance("null");
  } else {
    this->set_instance(version);
  }

  auto m_time = real_clock::now();

  // 删除时间同时作为版本排序依据，正文和计费大小都清零。
  this->set_mtime(m_time);
  this->set_accounted_size(0); //setting 0 as this is a delete marker
  this->set_obj_size(0); // setting 0 as this is a delete marker
  ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " size is: " << this->get_size() << dendl;
  rgw::sal::Attrs attrs;
  // 记录脏状态及删除属性，让本地头能区分删除操作。
  this->set_attrs_from_obj_state(dpp, y, attrs, true);
  bufferlist bl_val;
  bl_val.append(std::to_string(this->delete_marker));
  attrs[RGW_CACHE_ATTR_DELETE_MARKER] = std::move(bl_val);
  // 以新缓存版本构造头键，后续不创建正文块。
  std::string key = get_cache_block_prefix(this, this->version);

  bufferlist bl;
  ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): key is: " << key << dendl;
  // 腾挪空间失败则直接返回，不发布目录。
  auto ret = driver->get_policy_driver()->get_cache_policy()->eviction(dpp, attrs.size(), y);
  if (ret == 0) {
    // 先写本地空头，成功后才进入策略和目录。
    ret = driver->get_cache_driver()->put(dpp, key, bl, 0, attrs, y);
    if (ret == 0) {
      ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): version stored in update method is: " << version << dendl;
      // 把删除标记作为脏头登记，避免按干净读缓存淘汰。
      driver->get_policy_driver()->get_cache_policy()->update(dpp, key, 0, bl.length(), version, true, rgw::d4n::RefCount::NOOP, y);
      std::vector<std::string> exec_responses;
      // 更新最新头和版本集合，失败时先前的本地写入未回滚。
      ret = this->set_head_obj_dir_entry(dpp, &exec_responses , y, true, true);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for head object, ret=" << ret << dendl;
        return ret;
      }
      auto creationTime = ceph::real_clock::to_double(this->get_mtime());
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): key=" << key << dendl;
      std::string objEtag = "";
      // 回写项带删除标志和空实体标签，后台据此选择删除操作。
      driver->get_policy_driver()->get_cache_policy()->update_dirty_object(dpp, key, version, true, this->get_accounted_size(), creationTime, std::get<rgw_user>(this->get_bucket()->get_owner()), objEtag, this->get_bucket()->get_name(), this->get_bucket()->get_bucket_id(), this->get_key(), rgw::d4n::RefCount::NOOP, y);
    } else { //if get_cache_driver()->put()
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): put failed for key, ret=" << ret << " key: " << key << dendl;
      return ret;
    }
  } else {
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): eviction failed for key, ret=" << ret << dendl;
    return ret;
  }

  return 0;
}

/*This method maintains adds the following entries:
1. A hash entry that maintains the latest version for dirty objects (versioned and non-versioned) and non-versioned clean objects.
2. A "null" hash entry that maintains the same version as the latest hash entry - this is used when get/delete requests are received
for "null" versions, when bucket is non-versioned.
3. The "null" hash entry is overwritten when we have a "null" instance when bucket versioning is suspended.
4. A versioned hash entry for every version for a version enabled bucket - this helps in get/delete requests with version-id specified
5. Redis ordered set to maintain the order of dirty objects added for a version enabled bucket. Even when the bucket is non-versioned, this set maintains a "null" entry
6. Another ordered set to maintain a lexicographically sorted order of objects for a bucket - used for bucket listing */
// 分别维护最新头、实例头和列举集合，此实现未填充传入的执行响应。
int D4NFilterObject::set_head_obj_dir_entry(const DoutPrefixProvider* dpp, std::vector<std::string>* exec_responses, optional_yield y, bool is_latest_version, bool dirty)
{
  ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): object name: " << this->get_name() << " bucket name: " << this->get_bucket()->get_name() << dendl;
  rgw::d4n::CacheBlock block; 
  rgw::d4n::BlockDirectory* blockDir = this->driver->get_block_dir();
  // 从当前对象属性取列表所需的实体标签和属主信息。
  auto attrs = this->get_attrs();
  bufferlist bl_etag, bl_acl;
  auto etag_it = attrs.find(RGW_ATTR_ETAG);
  // 标签不存在时沿用空缓冲，例如新建删除标记。
  if (etag_it != attrs.end()) {
    bl_etag = etag_it->second;
  }
  auto etag = bl_etag.to_str();
  ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): etag: " << etag << dendl;

  auto acl_it = attrs.find(RGW_ATTR_ACL);
  RGWAccessControlPolicy policy;
  std::string user_id, display_name;
  // 没有访问策略时保留空属主，有策略但解码失败则中止。
  if (acl_it != attrs.end()) {
    auto bliter = acl_it->second.cbegin();
    try {
      // 解析二进制访问策略以提取所有者。
      policy.decode(bliter);
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): ERROR: could not decode policy, caught buffer::error" << dendl;
      return -EIO;
    }
    ACLOwner owner = policy.get_owner();
    // 此处按用户类型提取属主标识。
    rgw_user user = std::get<rgw_user>(owner.id);
    ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): INFO: user_d: " << user.to_str() << dendl;
    ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): INFO: display_name: " << owner.display_name << dendl;
    user_id = user.to_str();
    display_name = owner.display_name;
  }

  // 读取历史实例时跳过最新别名和名字集合，仍可登记实例头。
  if (is_latest_version) {
    std::string objName = this->get_name();
    // special handling for name starting with '_'
    // 转义前导下划线，避免与实例 OID 的前缀混淆。
    if (objName[0] == '_') {
      objName = "_" + this->get_name();
    }
    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): objName after special Handling: " << objName << dendl;
    // 头目录记录本机地址、秒级时间和计费大小，供列举直接使用。
    rgw::d4n::CacheObj object = rgw::d4n::CacheObj{
      .objName = objName,
      .bucketName = this->get_bucket()->get_bucket_id(),
      .creationTime = std::to_string(ceph::real_clock::to_double(this->get_mtime())),
      .dirty = dirty,
      .hostsList = { dpp->get_cct()->_conf->rgw_d4n_local_rgw_address },
      .etag = etag,
      .size = this->get_accounted_size(),
      .user_id = user_id,
      .display_name = display_name,
      };

    block.cacheObj = object;
    // 零起点零长度标识元数据头，版本字段指向实际本地键。
    block.blockID = 0;
    block.version = this->get_object_version();
    block.size = 0;
    block.deleteMarker = this->delete_marker;

    /* adding an entry to maintain latest version, to serve simple get requests (without any version)
       but not for a clean object that belongs to a versioned bucket, as we will get the latest version from backend store
       to simplify delete object (maintaining correct order of versions) */

    //dirty objects
    // 脏头尚不能依赖后端列出，需同时登记名字和版本。
    if (dirty) {
      auto redis_conn = this->driver->get_conn();
      auto redis_pool = this->driver->get_redis_pool();
      // 把同一次头发布的多条目录命令放进流水线。
      rgw::d4n::Pipeline p = rgw::d4n::Pipeline(redis_conn, redis_pool);
      p.start();
      // 排入无实例头供普通读取，入队出错立即返回。
      auto ret = blockDir->set(dpp, &block, y, &p);
      if (ret < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for head object with ret: " << ret << dendl;
        return ret;
      }
      /* bucket is non versioned, set a null instance
         even when the bucket is non versioned, a get with "null" version-id returns the latest version, similarly
         delete-obj with "null" as version-id deletes the latest version */
      // 未版本化桶还要让显式 null 查询指向同一缓存版本。
      if (!(this->get_bucket()->versioned())) {
        block.cacheObj.objName = "_:null_" + this->get_name();
        // 只改变目录别名，两个头共享相同的版本字段。
        ret = blockDir->set(dpp, &block, y, &p);
        if (ret < 0) {
          ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for null head object with ret: " << ret << dendl;
          return ret;
        }
      }
      std::string object_version;
      //add an entry to ordered set for both versioned and non versioned bucket
      // 未版本化或暂停时本次写入使用 null 成员，暂停前的历史实例仍可留在集合中。
      if (!this->get_bucket()->versioned() || !this->get_bucket()->versioning_enabled()) {
        object_version = "null";
      } else {
        object_version = this->get_object_version();
      }
      auto mtime = this->get_mtime();
      // 以修改时间的秒值为分数，倒序列举时先取较新的版本。
      auto score = ceph::real_clock::to_double(mtime);
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): Score of object name: "<< this->get_name() << " version: " << object_version << " is: "  << score << ret << dendl;
      rgw::d4n::ObjectDirectory* objDir = this->driver->get_obj_dir();
      // 对象目录以名字为范围记录实例，供版本列举和删除后提升使用。
      ret = objDir->zadd(dpp, &object, score, object_version, y, &p);
      if (ret < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): Failed to add version to ordered set with error: " << ret << dendl;
        return ret;
      }
      //add an entry to ordered set containing objects for bucket listing, set score to 0 always to lexicographically order the objects
      rgw::d4n::BucketDirectory* bucketDir = this->driver->get_bucket_dir();
      // 桶目录以原始名字为成员，同分数使名字可按字典序查询。
      ret = bucketDir->zadd(dpp, this->get_bucket()->get_bucket_id(), 0, this->get_name(), y, &p);
      if (ret < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): Failed to add object to ordered set with error: " << ret << dendl;
        return ret;
      }
      // 流水线没有用事务把头和两个集合绑定在一起，执行错误也未传回写入器。
      p.execute(dpp, y);
    } else { //for clean/non-dirty objects
      rgw::d4n::CacheBlock latest = block;
      // 干净头先查最新别名，按桶的版本状态决定补建、移除或覆盖。
      auto ret = blockDir->get(dpp, &latest, y);
      if (ret == -ENOENT) {
        // 仅未版本化桶在缺失时补建干净的最新头和 null 头。
        if (!(this->get_bucket()->versioned())) {
          auto redis_conn = this->driver->get_conn();
          auto redis_pool = this->driver->get_redis_pool();
          rgw::d4n::Pipeline p = rgw::d4n::Pipeline(redis_conn, redis_pool);
          p.start();
          //we can explore pipelining to send the two 'HSET' commands together
          // 排入普通读使用的最新头，入队失败就停止。
          ret = blockDir->set(dpp, &block, y, &p);
          if (ret < 0) {
              ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for head object with ret: " << ret << dendl;
            return ret;
          }
          //bucket is non versioned, set a null instance
          block.cacheObj.objName = "_:null_" + this->get_name();
          // 让显式 null 查询使用相同的干净版本。
          ret = blockDir->set(dpp, &block, y, &p);
          if (ret < 0) {
            ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for null head object with ret: " << ret << dendl;
            return ret;
          }
          // 执行两条头更新，不给干净对象另加桶名字。
          p.execute(dpp, y);
        }
      // 查询异常只记日志，仍可能继续写实例头。
      } else if (ret < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory get method failed for head object with ret: " << ret << dendl;
      } else { //head block is found
        /* for clean objects belonging to versioned buckets we will fetch the latest entry from backend store, hence removing latest head entry
           once a bucket transitions to a versioned state */
        // 版本化桶的干净最新版本由后端解析，清掉旧的最新别名。
        if (this->get_bucket()->versioned()) {
          ret = blockDir->del(dpp, &block, y);
          //Ignore a racing delete that could have deleted the latest block
          // 并发删除造成的缺失可忽略，其他删除错误也仅记日志。
          if (ret < 0 && ret != -ENOENT) {
            ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory del method failed for head object with ret: " << ret << dendl;
          }
        }
        /* even if the head block is found, overwrite existing values with new version in case of non-versioned bucket, clean objects
           and versioned and non-versioned buckets dirty objects */
        // 未版本化桶覆盖已有头时同步替换两个别名。
        if (!(this->get_bucket()->versioned())) {
          auto redis_conn = this->driver->get_conn();
          auto redis_pool = this->driver->get_redis_pool();
          rgw::d4n::Pipeline p = rgw::d4n::Pipeline(redis_conn, redis_pool);
          p.start();
          // 最新别名先排队，避免只准备显式 null 入口。
          ret = blockDir->set(dpp, &block, y, &p);
          if (ret < 0) {
            ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for head object with ret: " << ret << dendl;
            return ret;
          }
          //bucket is non versioned, set a null instance
          block.cacheObj.objName = "_:null_" + this->get_name();
          // 第二个别名仍指向同一内容版本。
          ret = blockDir->set(dpp, &block, y, &p);
          if (ret < 0) {
            ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for null head object with ret: " << ret << dendl;
            return ret;
          }
          // 这里也没有将流水线执行错误向上传递。
          p.execute(dpp, y);
        }//end-if !(this->get_bucket()->versioned())
      } //end-if ret = 0
    } //end-else
  }//end-if latest-version

  /* An entry corresponding to each instance will be needed to locate the head block
     this will also be needed for deleting an object from a version enabled bucket. */
  // 版本化桶另写实例头，这一步独立于前面的最新头更新。
  if (this->get_bucket()->versioned()) {
    std::string objName = this->get_oid();
    /* for null version, creating a "null" block specifically to differentiate between the latest entry and the null entry
       since oid does not take "null" into account */
    // 显式 null 或版本暂停时强制使用独立的 null 目录名。
    if (this->get_instance() == "null" || !this->get_bucket()->versioning_enabled()) {
      objName = "_:null_" + this->get_name();
    }
    // 实例头保留该版本的列表元数据和脏状态。
    rgw::d4n::CacheObj version_object = rgw::d4n::CacheObj{
    .objName = objName,
    .bucketName = this->get_bucket()->get_bucket_id(),
    .creationTime = std::to_string(ceph::real_clock::to_double(this->get_mtime())),
    .dirty = dirty,
    .etag = etag,
    .size = this->get_accounted_size(),
    .user_id = user_id,
    .display_name = display_name,
    };

    // 记录本机持有这个实例，便于后续定位。
    version_object.hostsList.insert({ dpp->get_cct()->_conf->rgw_d4n_local_rgw_address });

    // 用零长度头保存内部版本和删除标志。
    rgw::d4n::CacheBlock version_block = rgw::d4n::CacheBlock{
      .cacheObj = version_object,
      .blockID = 0,
      .version = this->get_object_version(),
      .deleteMarker = this->delete_marker,
      .size = 0,
    };

    // 直接更新实例目录，失败不会撤销先前发出的最新头流水线。
    auto ret = blockDir->set(dpp, &version_block, y);
    if (ret < 0) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for versioned head object with ret: " << ret << dendl;
      return ret;
    }
  }//end-if get_bucket_versioned()

  return 0;
}

// 按当前对象大小重建整组正文目录键，不逐一检查本地文件。
int D4NFilterObject::set_data_block_dir_entries(const DoutPrefixProvider* dpp, optional_yield y, std::string& version, bool dirty)
{
  rgw::d4n::BlockDirectory* blockDir = driver->get_block_dir();

  //update data block entries in directory
  off_t lst = this->get_size();
  ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Object size =" << lst << dendl;
  off_t fst = 0;
  std::vector<rgw::d4n::CacheBlock> blocks;
  // 起点从零递增，空对象不产生正文键。
  do {
    rgw::d4n::CacheBlock block;
    if (fst >= lst){
      break;
    }
    // 块尾取配置上限与对象末尾的较小值，长度单位为字节。
    off_t cur_size = std::min<off_t>(fst + dpp->get_cct()->_conf->rgw_max_chunk_size, lst);
    off_t cur_len = cur_size - fst;
    block.cacheObj.bucketName = this->get_bucket()->get_bucket_id();
    // 目录用对象 OID 和块范围定位，缓存版本另存为字段。
    block.cacheObj.objName = this->get_key().get_oid();
    block.size = cur_len;
    block.blockID = fst;

    fst += cur_len;
    blocks.emplace_back(block);
  } while(fst < lst);

  // 先批量查已有位置，读取失败就不继续发布。
  auto ret = blockDir->get(dpp, blocks, y);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "D4NFilterWriter::" << __func__ << "(): BlockDirectory pipelined get() method failed, ret=" << ret << dendl;
    return ret;
  }

  // 为每块补入本机并更新版本及脏状态。
  for (auto& block : blocks) {
    block.cacheObj.dirty = dirty;
    block.cacheObj.hostsList.insert(dpp->get_cct()->_conf->rgw_d4n_local_rgw_address);
    block.version = version;
  }
  // 批量写目录失败直接上报，本地正文没有在此清理。
  if ((ret = blockDir->set(dpp, blocks, y)) < 0) {
    ldpp_dout(dpp, 0) << "D4NFilterWriter::" << __func__ << "(): BlockDirectory pipelined set() method failed, ret=" << ret << dendl;
    return ret;
  }

  return 0;
}

// 先移除分区内容，再清理策略中的同名条目。
int D4NFilterObject::delete_cache_entry(const DoutPrefixProvider* dpp, const std::string key, optional_yield y) {
  int ret;
  // 本地删除失败时保留策略记录并返回驱动错误。
  if ((ret = driver->get_cache_driver()->delete_data(dpp, key, y)) == 0) { // Inline cache delete
    // 策略擦除返回布尔值，未找到时这里返回的仍是零。
    if (!(ret = driver->get_policy_driver()->get_cache_policy()->erase(dpp, key, y))) {
      ldpp_dout(dpp, 10) << "Failed to delete policy entry for: " << key << ", ret=" << ret << dendl;
      return ret;
    }
  } else {
    ldpp_dout(dpp, 10) << "Failed to delete object in cache for: " << key << ", ret=" << ret << dendl;
    return ret;
  }

  return 0;
}

// 条件写失败时按给定版本和当前对象长度逐块尝试清理。
int D4NFilterObject::delete_data_block_cache_entries(const DoutPrefixProvider* dpp, optional_yield y, std::string& version, bool dirty)
{
  //delete cache entries
  off_t lst = this->get_size();
  ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Object size =" << lst << dendl;
  off_t fst = 0;
  // 从对象起点重算范围，不使用先前各次写入的缓冲长度。
  do {
    if (fst >= lst){
      break;
    }
    // 末块必须使用实际字节数，否则无法匹配本地键。
    off_t cur_size = std::min<off_t>(fst + dpp->get_cct()->_conf->rgw_max_chunk_size, lst);
    off_t cur_len = cur_size - fst;

    // 每次用同一版本前缀加起点和长度定位正文。
    std::string key =  get_key_in_cache(get_cache_block_prefix(this, version), std::to_string(fst), std::to_string(cur_len));
    int ret;
    // 首次负错误即结束，余下块不会在本次调用继续删除。
    if ((ret = delete_cache_entry(dpp, key, y)) < 0) {
      return ret;
    }
    fst += cur_len;
  } while(fst < lst);

  return 0;
}

// 通过目录版本定位本地头，目录命中与成功读出属性是两步。
bool D4NFilterObject::check_head_exists_in_cache_get_oid(const DoutPrefixProvider* dpp, std::string& head_oid_in_cache, rgw::sal::Attrs& attrs, rgw::d4n::CacheBlock& blk, optional_yield y)
{
  rgw::d4n::BlockDirectory* blockDir = this->driver->get_block_dir();
  std::string objName = this->get_oid();
  //object oid does not contain "null" in case the instance is "null", so explicitly populating that
  // 显式 null 查询必须避开无实例的最新别名。
  if (this->have_instance() && this->get_instance() == "null") {
    objName = "_:null_" + this->get_name();
  }
  ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): objName: " << objName << dendl;
  rgw::d4n::CacheObj object = rgw::d4n::CacheObj{
        .objName = objName, //version-enabled buckets will not have version for latest version, so this will work even when version is not provided in input
        .bucketName = this->get_bucket()->get_bucket_id(),
        };

  // 目录的头记录固定使用零偏移和零长度。
  rgw::d4n::CacheBlock block = rgw::d4n::CacheBlock{
          .cacheObj = object,
          .blockID = 0,
          .size = 0
          };

  bool found_in_cache = true;
  int ret;
  //if the block corresponding to head object does not exist in directory, implies it is not cached
  // 查询成功先复制目录记录，调用者即使收到假也能检查删除标记。
  if ((ret = blockDir->get(dpp, &block, y)) == 0) {
    blk = block;

    std::string version;
    version = block.version;
    // 将目录中的实际缓存版本写回，后续正文读沿用该版本。
    this->set_object_version(version);

    /* for distributed cache-the blockHostsList can be used to determine if the head block resides on the localhost, then get the block from localhost, whether or not the block is dirty
       can be determined using the block entry. */

    std::string key = get_cache_block_prefix(this, version);
    // LFUDA 在同一把锁内查键和加引用，目录存在仍可能找不到本地策略项。
    if (this->driver->get_policy_driver()->get_cache_policy()->update_refcount_if_key_exists(dpp, key, rgw::d4n::RefCount::INCR, y)) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): Is block dirty: " << block.cacheObj.dirty << dendl;
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): version: " << block.version << dendl;
      head_oid_in_cache = get_cache_block_prefix(this, version);
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): Fetching attrs from cache for head obj id: " << head_oid_in_cache << dendl;
      // 读 SSD 属性期间靠引用阻止淘汰，读失败按本地缺失处理。
      auto ret = this->driver->get_cache_driver()->get_attrs(dpp, head_oid_in_cache, attrs, y);
      if (ret < 0) {
        found_in_cache = false;
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): CacheDriver get_attrs method failed." << dendl;
      }
      std::string key = head_oid_in_cache;
      // 无论读取是否成功都更新策略并减引用。
      this->driver->get_policy_driver()->get_cache_policy()->update(dpp, key, 0, 0, version, block.cacheObj.dirty, rgw::d4n::RefCount::DECR, y);
      // 此标志在取得引用后就会置位，不能单独证明属性读取成功。
      this->exists_in_cache = true;
    } else {
      found_in_cache = false;
    }
  // 目录缺失和其他查询错误都折算为未命中。
  } else if (ret == -ENOENT) { //if blockDir->get
    found_in_cache = false;
  } else {
    found_in_cache = false;
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): BlockDirectory get method failed, ret=" << ret << dendl;
  }

  // 删除标记即使存有本地头也不能当作可读正文。
  if (block.deleteMarker) {
    found_in_cache = false;
  }
  return found_in_cache;
}

// 优先使用缓存属性，回源成功后尽力填充本地头。
int D4NFilterObject::get_obj_attrs(optional_yield y, const DoutPrefixProvider* dpp)
{
  bool is_latest_version = true;
  // 在下层可能解析出实例之前区分普通读和指定版本读。
  if (this->have_instance()) {
    is_latest_version = false;
  }
  
  int ret;
  // 删除标记直接返回不存在，只有零才表示可回源的缺失。
  if ((ret = get_obj_attrs_from_cache(dpp, y)) == -ENOENT) {
    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): " << " object " << this->get_name() << " does not exist." << dendl;
    return -ENOENT;
  } else if (!ret) {
    // 缓存专用请求不允许从下层补齐头。
    if (cache_request) {
      return -ENOENT;
    }
    if(perfcounter) {
      perfcounter->inc(l_rgw_d4n_cache_misses);
    }
    std::string head_oid_in_cache;
    rgw::sal::Attrs attrs;
    std::string version;
    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): Fetching attrs from backend store." << dendl;
    // 后端属性读取失败直接上报，此后缓存填充失败则不改变读取结果。
    auto ret = next->get_obj_attrs(y, dpp);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to fetching attrs from backend store with ret: " << ret << dendl;
      return ret;
    }
  
    // 加载状态并从下层对象取得解析后的实例。
    this->load_obj_state(dpp, y);
    this->obj = next->get_obj();
    if (!this->obj.key.instance.empty()) {
      this->set_instance(this->obj.key.instance);
    }
    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): this->obj oid is: " << this->obj.key.name << "instance is: " << this->obj.key.instance << dendl;
    attrs = this->get_attrs();
    // 将状态字段补进头属性副本。
    this->set_attrs_from_obj_state(dpp, y, attrs);

    // 依据实例或标识标签确定缓存版本，空值只记录日志。
    calculate_version(dpp, y, version, attrs);
    if (version.empty()) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): version could not be calculated." << dendl;
    }
    std::string objName = this->get_name();
    head_oid_in_cache = get_cache_block_prefix(this, version);
    // 策略中已有同键头时先加引用，再就地更新属性。
    if (this->driver->get_policy_driver()->get_cache_policy()->update_refcount_if_key_exists(dpp, head_oid_in_cache, rgw::d4n::RefCount::INCR, y)) {
      ret = this->driver->get_cache_driver()->set_attrs(dpp, head_oid_in_cache, attrs, y);
    } else {
      // 缺少本地条目时先申请空间，再以空正文写入头。
      ret = this->driver->get_policy_driver()->get_cache_policy()->eviction(dpp, attrs.size(), y);
      if (ret == 0) {
        bufferlist bl;
        ret = this->driver->get_cache_driver()->put(dpp, head_oid_in_cache, bl, 0, attrs, y);
      } else {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to evict data, ret=" << ret << dendl;
      }
    }
    // 本地写成功才登记干净头并尝试更新目录。
    if (ret == 0) {
      ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " version stored in update method is: " << this->get_object_version() << dendl;
      // 以减引用方式更新策略，兼顾前面已取得引用的分支。
      this->driver->get_policy_driver()->get_cache_policy()->update(dpp, head_oid_in_cache, 0, 0, version, false, rgw::d4n::RefCount::DECR, y);
      // 是否发布最新别名取决于原请求是否指定版本。
      ret = set_head_obj_dir_entry(dpp, nullptr, y, is_latest_version);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for head object, ret=" << ret << dendl;
      }
    } else {
      // 填充失败也尝试归还已有引用，保留回源成功的结果。
      this->driver->get_policy_driver()->get_cache_policy()->update_refcount_if_key_exists(dpp, head_oid_in_cache, rgw::d4n::RefCount::DECR, y);
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): failed to cache head object in cache backend, ret=" << ret << dendl;
    }
  } else {
    if(perfcounter) {
      perfcounter->inc(l_rgw_d4n_cache_hits);
    }
  }

  return 0;
}

// 将单属性修改交给持有当前头的一侧。
int D4NFilterObject::modify_obj_attrs(const char* attr_name, bufferlist& attr_val,
                               optional_yield y, const DoutPrefixProvider* dpp,  uint32_t flags)
{
  Attrs update;
  update[(std::string)attr_name] = attr_val;
  std::string head_oid_in_cache;
  rgw::sal::Attrs attrs;
  rgw::d4n::CacheBlock block;
  // 已定位本地头时只更新缓存中的这个属性。
  if (check_head_exists_in_cache_get_oid(dpp, head_oid_in_cache, attrs, block, y)) {
    // 查头时的引用已归还，这里直接更新属性，失败不再向后端重复提交。
    if (auto ret = driver->get_cache_driver()->update_attrs(dpp, head_oid_in_cache, update, y); ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): CacheDriver update_attrs method failed with ret: " << ret << dendl;
      return ret;
    }
  } else {
    // 仅缓存请求遇到缺失不能修改后端。
    if (cache_request) {
      return -ENOENT;
    }

    // 删除标记下的同名后端对象也不能被更新。
    if (block.deleteMarker) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): object " << this->get_name() << " does not exist." << dendl;
      return -ENOENT;
    }

    // 普通缺失将属性值和日志标志传入下层。
    auto ret = next->modify_obj_attrs(attr_name, attr_val, y, dpp, flags);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): modify_obj_attrs of backend store failed with ret: " << ret << dendl;
      return ret;
    }
  }
  return 0;
}

// 删除一个属性，命中头但属性已不存在时可直接成功。
int D4NFilterObject::delete_obj_attrs(const DoutPrefixProvider* dpp, const char* attr_name,
                               optional_yield y)
{
  buffer::list bl;
  std::string head_oid_in_cache;
  rgw::sal::Attrs attrs;
  Attrs delattr;
  rgw::d4n::CacheBlock block;
  bool found_in_cache = false;
  // 用头查找结果决定后续是否允许回源。
  if (check_head_exists_in_cache_get_oid(dpp, head_oid_in_cache, attrs, block, y)) {
    found_in_cache = true;
    delattr.insert({attr_name, bl});
    Attrs currentattrs = this->get_attrs();
    rgw::sal::Attrs::iterator attr = delattr.begin();

    /* Ensure delAttr exists */
    // 按属性名匹配当前对象的属性表，不比较属性值。
    if (std::find_if(currentattrs.begin(), currentattrs.end(),
        [&](const auto& pair) { return pair.first == attr->first; }) != currentattrs.end()) {
      // 获取引用后才能删除，避免访问已被淘汰的头。
      if (this->driver->get_policy_driver()->get_cache_policy()->update_refcount_if_key_exists(dpp, head_oid_in_cache, rgw::d4n::RefCount::INCR, y)) {
        auto ret = driver->get_cache_driver()->delete_attrs(dpp, head_oid_in_cache, delattr, y);
        // 删除返回后先减引用，负错误再传给调用者。
        this->driver->get_policy_driver()->get_cache_policy()->update_refcount_if_key_exists(dpp, head_oid_in_cache, rgw::d4n::RefCount::DECR, y);
        if ( ret < 0) {
          ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): CacheDriver delete_attrs method failed with ret: " << ret << dendl;
          return ret;
        }
      } else {
        // 头在检查期间消失时重新按未命中处理。
        found_in_cache = false;
      }
    }
  } else {
    // 删除标记使该对象对属性操作不可见。
    if (block.deleteMarker) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): object " << this->get_name() << " does not exist." << dendl;
      return -ENOENT;
    }
  }
  if (!found_in_cache) {
    // 仅缓存请求不能借未命中删除下层属性。
    if (cache_request) {
      return -ENOENT;
    }
    // 普通缺失由下层按属性名执行删除。
    if (auto ret = next->delete_obj_attrs(dpp, attr_name, y); ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): delete_obj_attrs method of backend store failed with ret: " << ret << dendl;
      return ret;
    }
  }

  return 0;
}

// 不经桶创建时只包装下层对象和驱动。
std::unique_ptr<Object> D4NFilterDriver::get_object(const rgw_obj_key& k)
{
  std::unique_ptr<Object> o = next->get_object(k);

  return std::make_unique<D4NFilterObject>(std::move(o), this);
}

// 普通原子 PUT 在此接入 D4N，创建下层写入器不代表会立即使用它。
std::unique_ptr<Writer> D4NFilterDriver::get_atomic_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  uint64_t olh_epoch,
				  const std::string& unique_tag)
{
  // 解包目标对象，保留属主、尾部放置规则、逻辑头时期和请求标签。
  std::unique_ptr<Writer> writer = next->get_atomic_writer(dpp, y, nextObject(obj),
							   owner, ptail_placement_rule,
							   olh_epoch, unique_tag);

  // 包装接管下层写入器并借用目标对象，PUT 在工厂返回后才按请求头设置仅缓存标志。
  return std::make_unique<D4NFilterWriter>(std::move(writer), this, obj, dpp, true, y);
}

// 停机时派发连接取消，再依次释放本层资源并通知下层。
void D4NFilterDriver::shutdown()
{
  // call cancel() on the connection's executor
  // 按值捕获连接使其存活到取消调用，派发后没有同步等待完成。
  boost::asio::dispatch(conn->get_executor(), [c = conn] { c->cancel(); });

  // LFUDA 借用分区指针，显式停机却先释放分区，直到销毁策略时才等待后台线程退出。
  cacheDriver.reset();
  objDir.reset();
  blockDir.reset();
  bucketDir.reset();
  policyDriver.reset();

  // 本层释放后再关闭提供持久存储的驱动。
  next->shutdown();
}

// 包装下层读操作，保留回源和范围读取能力。
std::unique_ptr<Object::ReadOp> D4NFilterObject::get_read_op()
{
  std::unique_ptr<ReadOp> r = next->get_read_op();
  return std::make_unique<D4NFilterReadOp>(std::move(r), this);
}

// 包装下层删除操作，以便缓存处理后按需传递删除参数。
std::unique_ptr<Object::DeleteOp> D4NFilterObject::get_delete_op()
{
  std::unique_ptr<DeleteOp> d = next->get_delete_op();
  return std::make_unique<D4NFilterDeleteOp>(std::move(d), this);
}

// 准备读取所需的头和条件参数，缓存未命中时交给下层准备。
int D4NFilterObject::D4NFilterReadOp::prepare(optional_yield y, const DoutPrefixProvider* dpp)
{
  //set a flag to show that incoming instance has no version specified
  bool is_latest_version = true;
  // 保存原始版本选择，避免把后端解析出的实例误当成指定版本读。
  if (source->have_instance()) {
    is_latest_version = false; 
  }

  int ret;
  // 删除标记直接遮蔽后端对象，普通缺失才允许继续。
  if ((ret = source->get_obj_attrs_from_cache(dpp, y)) == -ENOENT) {
    ldpp_dout(dpp, 10) << "D4NFilterObject::D4NFilterReadOp::" << __func__ << "(): object " << source->get_name() << " does not exist." << dendl;
    return -ENOENT;
  } else if (!ret) {
    // 仅缓存请求在缺头时立即结束。
    if (source->is_cache_request()) {
      return -ENOENT;
    }
    if(perfcounter) {
      perfcounter->inc(l_rgw_d4n_cache_misses);
    }
    std::string head_oid_in_cache;
    rgw::sal::Attrs attrs;
    std::string version;
    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): fetching head object from backend store" << dendl;
    // 将条件及分段参数交给下层检查，准备失败不再填充缓存。
    next->params = params;
    auto ret = next->prepare(y, dpp);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): next->prepare method failed, ret=" << ret << dendl;
      return ret;
    }

    // 从下层拿到分段数量，决定是否沿用已准备的范围。
    params.parts_count = next->params.parts_count;
    // the load_obj_state() reload replaces a part's size with the whole-object size,
    // so keep a part's prepared offset/size only for non-multipart partNumber=1.
    // 没有分段计数时保留下层给出的起点及整对象长度。
    if (!params.parts_count) {
      params.part_ofs = next->params.part_ofs;
      params.full_obj_size = next->params.full_obj_size;
    }
    // 加载对象状态作为缓存头的来源。
    this->source->load_obj_state(dpp, y);
    attrs = source->get_attrs();
    // 补齐状态属性并固定此次读取使用的缓存版本。
    source->set_attrs_from_obj_state(dpp, y, attrs);
    source->calculate_version(dpp, y, version, attrs);
    if (version.empty()) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): version could not be calculated." << dendl;
    }

    // 加密对象还要保留按块恢复所需的长度向量。
    this->source->set_attr_crypt_parts(dpp, y, attrs);

    bufferlist bl;
    head_oid_in_cache = get_cache_block_prefix(source, version);
    // 以属性项数申请空间，填充失败不否定已完成的后端准备。
    ret = source->driver->get_policy_driver()->get_cache_policy()->eviction(dpp, attrs.size(), y);
    if (ret == 0) {
      // 只写零长度头，正文等迭代时按需读取。
      ret = source->driver->get_cache_driver()->put(dpp, head_oid_in_cache, bl, 0, attrs, y);
      if (ret == 0) {
        ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " version stored in update method is: " << this->source->get_object_version() << dendl;
        // 策略将回源头登记为干净条目。
        source->driver->get_policy_driver()->get_cache_policy()->update(dpp, head_oid_in_cache, 0, bl.length(), version, false, rgw::d4n::RefCount::NOOP, y);
        // 原请求指定历史实例时不改最新别名，目录失败仅记录。
        ret = source->set_head_obj_dir_entry(dpp, nullptr, y, is_latest_version);
        if (ret < 0) {
          ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): BlockDirectory set method failed for head object, ret=" << ret << dendl;
        }
      } else {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): put for head object failed, ret=" << ret << dendl;
      }
    } else {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): failed to cache head object during eviction, ret=" << ret << dendl;
    }
  } else {
    /* 
      The following if statement handles the following:
      1. When part_num is given: if it is anything other than 1 and if source is not multipart, then return error
      2. When part_num is 0 and source is multipart
      In both the cases the head is fetched from the backend store.
    */
    // 即使未给分段编号，分段对象也要走下层准备。
    if (params.part_num || (!params.part_num && source->is_multipart())) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): source->is_multipart()= " << source->is_multipart() << dendl;
      if (params.part_num) { 
	ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): *(params.part_num)= " << *(params.part_num) << dendl;
      }
      if (!source->is_multipart()) {
        // 普通对象只接受编号一，其他编号没有对应内容。
        if (params.part_num && *(params.part_num) != 1) {
          return -ERR_INVALID_PART;
        }
        // partNumber 1 on a non-multipart object spans the whole object: full range.
        // accounted_size is the plaintext size for plain/CBC/AEAD/compressed.
        // 普通对象的唯一一段从零开始，长度取计费字节数。
        params.part_ofs = 0;
        params.full_obj_size = source->get_accounted_size();
      } else {
        // the base filter forwards params to next and copies the results back.
        // 分段对象交给基类转发并复制下层解析出的参数。
        return FilterReadOp::prepare(y, dpp);
      }
    }
    bufferlist etag_bl;
    // 本地条件判断需要实体标签，无法取得时统一报参数错误。
    if (get_attr(dpp, RGW_ATTR_ETAG, etag_bl, y) < 0) {
      return -EINVAL;
    }

    if (params.mod_ptr || params.unmod_ptr) {
      // 有排除标签条件时跳过修改时间下限检查。
      if (params.mod_ptr && !params.if_nomatch) {
	ldpp_dout(dpp, 10) << "If-Modified-Since: " << *params.mod_ptr << " Last-Modified: " << source->get_mtime() << dendl;
	// 修改时间未严格晚于下限时通知调用者内容未修改。
	if (!(*params.mod_ptr < source->get_mtime())) {
	  return -ERR_NOT_MODIFIED;
	}
      }

      // 有匹配标签条件时跳过未修改时间上限检查。
      if (params.unmod_ptr && !params.if_match) {
	ldpp_dout(dpp, 10) << "If-Modified-Since: " << *params.unmod_ptr << " Last-Modified: " << source->get_mtime() << dendl;
	// 对象比指定时间更新则前置条件失败。
	if (*params.unmod_ptr < source->get_mtime()) {
	  return -ERR_PRECONDITION_FAILED;
	}
      }
    }

    if (params.if_match) {
      // 去掉请求标签的引号，按缓存标签的字节数比较。
      std::string if_match_str = rgw_string_unquote(params.if_match);
      ldpp_dout(dpp, 10) << "If-Match: " << if_match_str << " ETAG: " << etag_bl.c_str() << dendl;

      // 匹配条件不成立时不进入正文读取。
      if (if_match_str.compare(0, etag_bl.length(), etag_bl.c_str(), etag_bl.length()) != 0) {
	return -ERR_PRECONDITION_FAILED;
      }
    }
    if (params.if_nomatch) {
      // 排除标签命中时返回未修改，区别于匹配失败。
      std::string if_nomatch_str = rgw_string_unquote(params.if_nomatch);
      ldpp_dout(dpp, 10) << "If-No-Match: " << if_nomatch_str << " ETAG: " << etag_bl.c_str() << dendl;
      if (if_nomatch_str.compare(0, etag_bl.length(), etag_bl.c_str(), etag_bl.length()) == 0) {
	return -ERR_NOT_MODIFIED;
      }
    }

    // 调用者提供输出位置时回填缓存的最后修改时间。
    if (params.lastmod) {
      *params.lastmod = source->get_mtime();
    }

    if(perfcounter) {
      perfcounter->inc(l_rgw_d4n_cache_hits);
    }
  }
  
  return 0;
}

// 取消路径只排空在途读取，不再把这批结果交给客户端。
void D4NFilterObject::D4NFilterReadOp::cancel() {
  aio->drain();
}

// 汇集剩余异步结果，交付失败时也要清理尚未归还的块引用。
int D4NFilterObject::D4NFilterReadOp::drain(const DoutPrefixProvider* dpp, optional_yield y) {
  // 等限流器交还最后一批，再与先完成的结果一起排序交付。
  auto c = aio->drain();
  int r = flush(dpp, std::move(c), y);
  std::string version = source->get_object_version();
  std::string prefix = source->get_prefix();
  // 已交付的记录已移除，余项在此减引用后仍留在表中，重复排空会再次遍历。
  for (auto it : blocks_info) {
    std::pair<uint64_t, uint64_t> ofs_len_pair = it.second;
    uint64_t ofs = ofs_len_pair.first;
    uint64_t len = ofs_len_pair.second;
    // 用完整块范围还原键，不能用客户端只读的局部长度。
    std::string oid_in_cache = prefix + CACHE_DELIM + std::to_string(ofs) + CACHE_DELIM + std::to_string(len);
    // 归还未交付块的引用，使淘汰策略可再次选择它。
    source->driver->get_policy_driver()->get_cache_policy()->update_refcount_if_key_exists(dpp, oid_in_cache, rgw::d4n::RefCount::DECR, y);
  }
  // 此处只检查 flush 的返回码，队首偏移有缺口时即使还有未交付结果也可能返回零。
  if (r < 0) {
    cancel();
    return r;
  }
  return 0;
}

// 以对象内偏移排序缓存读结果，只发送从预期位置开始的连续数据。
int D4NFilterObject::D4NFilterReadOp::flush(const DoutPrefixProvider* dpp, rgw::AioResultList&& results, optional_yield y) {
  // 先检查整批错误，失败的批次不进入有序队列。
  int r = rgw::check_for_errors(results);

  if (r < 0) {
    return r;
  }

  std::list<bufferlist> bl_list;

  // 请求编号就是首个要交付的绝对字节位置。
  auto cmp = [](const auto& lhs, const auto& rhs) { return lhs.id < rhs.id; };
  results.sort(cmp); // merge() requires results to be sorted first
  // 合入此前因前序块未到而暂存的结果。
  completed.merge(results, cmp); // merge results in sorted order

  ldpp_dout(dpp, 20) << "D4NFilterObject::In flush:: " << dendl;

  // 队首有缺口时保留后续结果，等待下一次完成通知。
  while (!completed.empty() && completed.front().id == offset) {
    auto bl = std::move(completed.front().data);

    ldpp_dout(dpp, 20) << "D4NFilterObject::flush:: calling handle_data for offset: " << offset << " bufferlist length: " << bl.length() << dendl;

    bl_list.push_back(bl);
    // 复制请求可没有客户端，普通请求则按顺序交付数据。
    if (client_cb) {
      int r = client_cb->handle_data(bl, 0, bl.length());
      // 拒收时队首数据已移出但节点未弹出，外层 drain 再次调用 flush 时仍会遇到它。
      if (r < 0) {
        return r;
      }
    }
    // 以交付位置反查完整块的起点和长度。
    auto it = blocks_info.find(offset);
    if (it != blocks_info.end()) {
      std::string version = source->get_object_version();
      std::string prefix = source->get_prefix();
      std::pair<uint64_t, uint64_t> ofs_len_pair = it->second;
      uint64_t ofs = ofs_len_pair.first;
      uint64_t len = ofs_len_pair.second;

      // 范围读的首块可能从中间开始，策略键仍指向整块。
      std::string oid_in_cache = get_key_in_cache(prefix, std::to_string(ofs), std::to_string(len));

      ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " calling update for offset: " << offset << " adjusted offset: " << ofs  << " length: " << len << " oid_in_cache: " << oid_in_cache << dendl;
      ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " version stored in update method is: " << version << " " << source->get_object_version() << dendl;
      // 保留原有脏状态，更新访问权重并释放读引用。
      source->driver->get_policy_driver()->get_cache_policy()->update(dpp, oid_in_cache, ofs, len, version, std::nullopt, rgw::d4n::RefCount::DECR, y);
      // 删除已归还的记录，避免排空阶段重复减引用。
      blocks_info.erase(it);
      // 缓存内复制还需把本次命中的数据写入目标版本。
      if (source->dest_object && source->dest_bucket) {
        D4NFilterObject* d4n_dest_object = dynamic_cast<D4NFilterObject*>(source->dest_object);
        std::string dest_version = d4n_dest_object->get_object_version();
        rgw::d4n::CacheBlock dest_block;
        // 目标位置取目标桶和对象，块边界沿用源块。
        dest_block.cacheObj.objName = source->dest_object->get_oid();
        dest_block.cacheObj.bucketName = source->dest_bucket->get_bucket_id();
        dest_block.cacheObj.dirty = true; //writing to cache
        dest_block.blockID = ofs;
        dest_block.size = len;
        dest_block.cacheObj.hostsList.insert(dpp->get_cct()->_conf->rgw_d4n_local_rgw_address);
        dest_block.version = dest_version;
        dest_block.cacheObj.dirty = true;
        // 以目标版本另建本地键，源和目标不能共享策略条目。
        std::string key =  get_key_in_cache(get_cache_block_prefix(source->dest_object, dest_version), std::to_string(ofs), std::to_string(len));
        // 为目标块腾出空间，失败时此分支仅记录日志。
        auto ret = source->driver->get_policy_driver()->get_cache_policy()->eviction(dpp, dest_block.size, y);
        if (ret == 0) {
          rgw::sal::Attrs attrs;
          ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " destination object version in update method is: " << dest_version << dendl;
          // destination key is the same as key
          // 写入实际读出的字节，成功后登记为待回写的目标块。
          ret = source->driver->get_cache_driver()->put(dpp, key, bl, bl.length(), attrs, y);
          if (ret == 0) {
            source->driver->get_policy_driver()->get_cache_policy()->update(dpp, key, ofs, bl.length(), dest_version, true, rgw::d4n::RefCount::NOOP, y);
          }
          // 目录写入在本地写成功判断之外，失败也不会从这里返回。
          if (ret = source->driver->get_block_dir()->set(dpp, &dest_block, y); ret < 0){
            ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " BlockDirectory set failed with ret: " << ret << dendl;
          }
        } else {
          ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << " eviction returned ret: " << ret << dendl;
        }
      }
    } else {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << " offset not found: " << offset << dendl;
    }
  
    // 按实际交付长度推进期望位置，再释放完成节点。
    offset += bl.length();
    completed.pop_front_and_dispose(std::default_delete<rgw::AioResultEntry>{});
    if(perfcounter) {
      perfcounter->inc(l_rgw_d4n_cache_hits);
    }
  }

  ldpp_dout(dpp, 20) << "D4NFilterObject::returning from flush:: " << dendl;
  return 0;
}

// 先尝试从本地按块异步读取，遇到需回源的缺口再切换到下层。
int D4NFilterObject::D4NFilterReadOp::iterate(const DoutPrefixProvider* dpp, int64_t ofs, int64_t end,
                        RGWGetDataCB* cb, optional_yield y) 
{
  //special handling in case object size is zero
  // 零长度对象没有可计算的块边界，直接完成。
  if (source->get_size() == 0) {
    return 0;
  }

  // 窗口按字节限制缓存读的在途开销。
  const uint64_t window_size = g_conf()->rgw_get_obj_window_size;
  std::string version = source->get_object_version();
  std::string prefix = get_cache_block_prefix(source, version);

  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << "prefix: " << prefix << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << "oid: " << source->get_key().get_oid() << " ofs: " << ofs << " end: " << end << dendl;

  // 本地和回源分别使用客户端指针与包装回调，二者共享同一源前缀。
  this->client_cb = cb;
  this->cb->set_client_cb(cb, dpp, &y);
  source->set_prefix(prefix);

  // 小对象以实际大小为块长，区间两端均包含在请求内。
  uint64_t max_chunk_size = std::min(g_conf()->rgw_max_chunk_size, source->get_size());
  uint64_t start_part_num = 0;
  uint64_t part_num = ofs/max_chunk_size; //part num of ofs wrt start of the object
  // 向下对齐起点，首块多读的前缀不应交给客户端。
  uint64_t adjusted_start_ofs = part_num*max_chunk_size; //in case of ranged request, adjust the start offset to the beginning of a chunk/ part
  uint64_t start_diff_ofs = ofs - adjusted_start_ofs; //difference between actual start offset and adjusted start offset
  // 从对齐后的首字节算到请求末字节，故长度加一。
  off_t len = (end - adjusted_start_ofs) + 1;
  uint64_t num_parts = (len%max_chunk_size) == 0 ? len/max_chunk_size : (len/max_chunk_size) + 1; //calculate num parts based on adjusted offset
  uint64_t last_part_num = end/max_chunk_size;
  // 尾端向上扩到整块，但不能超过对象最后一个字节。
  uint64_t adjusted_end_ofs = std::min(((last_part_num + 1)*max_chunk_size - 1), (source->get_size() - 1)); //align end offset to max_chunk_size boundary in case of ranged request
  uint64_t end_diff_ofs = adjusted_end_ofs - end; //difference between actual end offset and adjusted end offset
  // 剩余对齐字节数用于构造末块的实际缓存键。
  uint64_t adjusted_len = (adjusted_end_ofs - adjusted_start_ofs) + 1;
  //len_to_read is the actual length read from a part/ chunk in cache, while part_len is the length of the chunk/ part in cache 
  uint64_t cost = 0, len_to_read = 0, part_len = 0;

  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << " adjusted_start_offset: " << adjusted_start_ofs << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << " adjusted_end_ofs: " << adjusted_end_ofs << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << " adjusted_len: " << adjusted_len << dendl;
  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << " len: " << len << dendl;

  // 指定分段编号的分段对象跳过本地块循环。
  if ((params.part_num && !source->is_multipart()) || !params.part_num) {
    // 用请求窗口和可选协程上下文创建异步限流器。
    aio = rgw::make_throttle(window_size, y);

    ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << "max_chunk_size " << max_chunk_size << " num_parts " << num_parts << dendl;

    // 首个可交付位置是原始请求起点，与对齐的块起点可能不同。
    this->offset = ofs;

    rgw::d4n::CacheBlock block;
    block.cacheObj.objName = source->get_key().get_oid();
    block.cacheObj.bucketName = source->get_bucket()->get_bucket_id();

    // 每轮处理一个对齐块，分别计算文件内偏移、交付位置和读取开销。
    do {
      uint64_t id = adjusted_start_ofs, read_ofs = 0; //read_ofs is the actual offset to start reading from the current part/ chunk
      // 末块只读到请求终点，策略键和窗口开销仍按完整末块计算。
      if (start_part_num == (num_parts - 1)) {
        len_to_read = adjusted_len - end_diff_ofs;
        part_len = adjusted_len;
        cost = adjusted_len;
      } else {
        len_to_read = max_chunk_size;
        cost = max_chunk_size;
        part_len = max_chunk_size;
      }
      // 首块扣除多出的前缀，单块请求还会继承上面的尾部裁剪。
      if (start_part_num == 0) {
        len_to_read -= start_diff_ofs;
        id += start_diff_ofs;
        read_ofs = start_diff_ofs;
      }

      // 块目录和本地键都按完整范围查找。
      block.blockID = adjusted_start_ofs;
      block.size = part_len;

      ceph::bufferlist bl;
      std::string oid_in_cache = get_key_in_cache(prefix, std::to_string(adjusted_start_ofs), std::to_string(part_len));

      ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ <<  " " << __LINE__ << "(): READ FROM CACHE: oid=" << oid_in_cache << " length to read is: " << len_to_read << " part num: " << start_part_num << 
      " read_ofs: " << read_ofs << " part len: " << part_len << dendl;

      int ret;
      auto policy = source->driver->get_policy_driver()->get_cache_policy();
      auto cache_driver = source->driver->get_cache_driver();
      auto block_dir = source->driver->get_block_dir();
      // 在策略锁内确认条目仍在并加引用，引用跨越异步读取。
      if (policy->update_refcount_if_key_exists(dpp, oid_in_cache, rgw::d4n::RefCount::INCR, y) > 0) {
        ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): " << __LINE__ << ": READ FROM CACHE: oid_in_cache=" << oid_in_cache << dendl;
        // Read From Cache
        // SSD 回调借用限流器和结果节点，填好数据及错误码后用 put 将节点转入完成队列。
        auto completed = cache_driver->get_async(dpp, y, aio.get(), oid_in_cache, read_ofs, len_to_read, cost, id);
        // 先记录当前编号对应的完整块，再处理可能已包含它的结果。
        this->blocks_info.insert(std::make_pair(id, std::make_pair(adjusted_start_ofs, part_len)));
        ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): Info: flushing data for oid: " << oid_in_cache << dendl;
        // 每批尝试推进有序交付，不要求当前块已返回。
        auto r = flush(dpp, std::move(completed), y);
        if (r < 0) {
          // 交付失败后仍排空已提交读取，向上保留首个错误。
          drain(dpp, y);
          ldpp_dout(dpp, 0) << "D4NFilterObject::iterate:: " << __func__ << "(): Error: failed to flush, ret=" << r << dendl;
          return r;
        }
      } else { // else - if update_refcount_if_key_exists
        int r = -1;
        // 本地策略未命中时再查共享目录的版本和持有者。
        if ((ret = block_dir->get(dpp, &block, y)) == 0) {
          // 版本不符时排空后从当前块回源，已交付的前缀不会撤回，也没有要求重试整次读。
          if (block.version != version) {
            // TODO: If data has already been returned for any older versioned block, then return ‘retry’ error
            ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): Info: Version mismatch, draining data for oid: " << oid_in_cache << dendl;
            auto r = drain(dpp, y);
            if (r < 0) {
              ldpp_dout(dpp, 0) << "D4NFilterObject::iterate:: " << __func__ << "(): Error: failed to drain, ret=" << r << dendl;
              return r;
            }
            break;
          } //end if block.version != version
          // 目录可能仍列出已无此块的本机地址。
          auto it = block.cacheObj.hostsList.find(dpp->get_cct()->_conf->rgw_d4n_local_rgw_address);
          auto hostsListSize = block.cacheObj.hostsList.size();
          if (it != block.cacheObj.hostsList.end()) {
            // 尝试移除本机，下面的局部数量只在调用返回负值时递减。
            if ((r = block_dir->remove_host(dpp, &block, dpp->get_cct()->_conf->rgw_d4n_local_rgw_address, y)) < 0) {
              ldpp_dout(dpp, 10) << "D4NFilterObject::iterate:: " << __func__ << "(): Error: failed to remove incorrect host from block with oid=" << oid_in_cache <<", ret=" << r << dendl;
              hostsListSize = hostsListSize - 1;
            }
          }
          // 持有者计数非零时没有发起远端读，也没有跳出循环回源，交付序列可能留下缺口。
          if (hostsListSize > 0) { /* Remote copy */
            ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): Block with oid=" << oid_in_cache << " found in remote cache." << dendl;
            // TODO: Retrieve remotely
            // Policy decision: should we cache remote blocks locally?
          } else {
            ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): Info: draining data for oid: " << oid_in_cache << dendl;
            // 持有者数为零时先完成前面命中的块，再回源。
            auto r = drain(dpp, y);
            if (r < 0) {
              ldpp_dout(dpp, 0) << "D4NFilterObject::iterate:: " << __func__ << "(): Error: failed to drain, ret=" << r << dendl;
              return r;
            }
            break;
          }
        } else { // else - if source->driver->get_block_dir()->get
          ldpp_dout(dpp, 5) << "Failed to fetch block for: " << block.cacheObj.objName << " blockID: " << block.blockID << " block size: " << block.size << ", ret=" << ret << dendl;
          ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): Info: draining data for oid: " << oid_in_cache << dendl;
          // 目录查询失败也先排空，交付失败则不再回源。
          auto r = drain(dpp, y);
          if (r < 0) {
            ldpp_dout(dpp, 10) << "D4NFilterObject::iterate:: " << __func__ << "(): Error: failed to drain, ret=" << r << dendl;
            return r;
          }
          break;
        }
      } //end - else
      // 到达最后一块时直接返回排空结果，不再进入下层迭代。
      if (start_part_num == (num_parts - 1)) {
        ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): Info: draining data for oid: " << oid_in_cache << dendl;
        return drain(dpp, y);
      } else {
        // 后续块的起点按整块推进，剩余长度同步扣减。
        adjusted_start_ofs += max_chunk_size;
      }

      start_part_num += 1;
      adjusted_len -= max_chunk_size;
    } while (start_part_num < num_parts);
  }

  // 需要回源却只允许访问缓存时返回不存在，先前可能已交付部分数据。
  if (source->cache_request) {
    return -ENOENT;
  }

  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): Fetching object from backend store" << dendl;

  Attrs obj_attrs;
  if (source->has_attrs()) {
    obj_attrs = source->get_attrs();
  }

  // 传入首块跳过量、总范围和当前块序号，让回调区分已命中的前段。
  this->cb->set_start_ofs(start_diff_ofs);
  this->cb->set_len(len);
  this->cb->set_adjusted_start_ofs(adjusted_start_ofs);
  this->cb->set_part_num(start_part_num);
  this->cb->set_num_parts(num_parts);
  ldpp_dout(dpp, 20) << "D4NFilterObject::iterate:: " << __func__ << "(): adjusted_start_ofs: " << adjusted_start_ofs << " end: " << end << dendl;
  // 从尚未处理的对齐块起读到对齐尾端，回调负责裁剪和缓存。
  auto r = next->iterate(dpp, adjusted_start_ofs, adjusted_end_ofs, this->cb.get(), y);
  //calculate the number of blocks read from backend store, and increment the perfcounter using that
  if(perfcounter) {
    uint64_t len_to_read_from_store = ((adjusted_end_ofs - adjusted_start_ofs) + 1);
    uint64_t num_blocks = (len_to_read_from_store%max_chunk_size) == 0 ? len_to_read_from_store/max_chunk_size : (len_to_read_from_store/max_chunk_size) + 1;
    perfcounter->inc(l_rgw_d4n_cache_misses, num_blocks);
  }
  
  // 下层失败时不刷新剩余片段或批量发布目录。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "D4NFilterObject::iterate:: " << __func__ << "(): Error: failed to fetch object from backend store, ret=" << r << dendl;
    return r;
  }
  /* Copy params out of next */
  // 成功后带回下层参数，再触发尾块和目录收尾。
  params = next->params;
  return this->cb->flush_last_part();
}

// 从对象属性表取单个字段，缺键时可直接查询下层读操作。
int D4NFilterObject::D4NFilterReadOp::get_attr(const DoutPrefixProvider* dpp, const char* name, bufferlist& dest, optional_yield y)
{
  rgw::sal::Attrs& attrs = source->get_attrs();
  // 只有整张表为空才先尝试恢复对象属性。
  if (attrs.empty()) {
    auto ret = source->get_obj_attrs(y, dpp);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Error: failed to fetch attrs, ret=" << ret << dendl;
      return ret;
    }
    //get_obj_attrs() calls set_attrs() internally, hence get_attrs() can be invoked to get the latest attrs.
    attrs = source->get_attrs();
  }
  // 按名称定位字段，缺少该键并不等同于对象不存在。
  auto it = attrs.find(name);
  if (it == attrs.end()) {
    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Attribute value NOT found for attr name= " << name << dendl;
    // 这里直接委托下层，未再次判断缓存专用标志。
    return next->get_attr(dpp, name, dest, y);
  }

  // 命中后将值复制到调用者的输出缓冲。
  dest = it->second;
  return 0;
}

// 将残留缓冲作为收尾输入，即使为空也会触发目录更新。
int D4NFilterObject::D4NFilterReadOp::D4NFilterGetCB::flush_last_part()
{
  // 置位后再次进入数据回调不会向客户端重复发送。
  last_part = true;
  return handle_data(bl_rem, 0, bl_rem.length());
}

// 先向客户端交付请求范围，再用回源字节组装缓存块。
int D4NFilterObject::D4NFilterReadOp::D4NFilterGetCB::handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len)
{
  auto rgw_max_chunk_size = g_conf()->rgw_max_chunk_size;
  ldpp_dout(dpp, 20) << __func__ << ": bl_ofs is: " << bl_ofs << " bl_len is: " << bl_len << " part_num: " << part_num << dendl;
  ldpp_dout(dpp, 20) << __func__ << ": start_ofs is: " << start_ofs << " end_ofs is: " << end_ofs << " part_num: " << part_num << dendl;
  // 只有非收尾且缓冲不超过配置块长时才进入转发路径。
  if (!last_part && bl.length() <= rgw_max_chunk_size) {
    // 复制时无客户端，仍继续执行后面的本地写入。
    if (client_cb) {
      int r = 0;
      //ranged request
      // 首段起点有偏差时先处理前缀，这一分支与末段裁剪互斥。
      if (bl_ofs != start_ofs && part_num == 0) {
        // 当前片段覆盖请求起点时，只复制起点后的部分。
        if (start_ofs < bl_len) { // this can happen in case of multipart where each chunk returned is not always of size rgw_max_chunk_size
          off_t bl_part_len = bl_len - start_ofs;
          ldpp_dout(dpp, 20) << __func__ << ": bl_part_len is: " << bl_part_len << dendl;
          bufferlist bl_part;
          bl.begin(start_ofs).copy(bl_part_len, bl_part);
          ldpp_dout(dpp, 20) << __func__ << ": bl_part.length() is: " << bl_part.length() << dendl;
          // 发送裁剪后的新缓冲，累计已发字节和段序号。
          r = client_cb->handle_data(bl_part, 0, bl_part_len);
          part_num += 1;
          len_sent += bl_part_len;
        } else {
          // 整段位于请求起点之前时，将尚需跳过的字节留给下次回调。
          start_ofs = start_ofs - bl_len; //re-adjust the offset
          ldpp_dout(dpp, 20) << __func__ << ": New value ofs is: " << start_ofs << dendl;
        }
      // 最后一段超过长度上限时只发送余下的有效字节。
      } else if (part_num == (num_parts - 1) && (len_sent + bl_len) > len) {
        uint64_t extra = (len_sent + bl_len) - len;
        uint64_t len_to_send = bl_len - extra;
        bufferlist bl_part;
        bl.begin(bl_ofs).copy(len_to_send, bl_part);
        ldpp_dout(dpp, 20) << __func__ << ": last part bl_part.length() is: " << bl_part.length() << dendl;
        // 裁剪后的缓冲以零为起始位置交给上层。
        r = client_cb->handle_data(bl_part, 0, bl_part.length());
      } else {
        // 未裁剪时直接传递下层提供的缓冲区间。
        r = client_cb->handle_data(bl, bl_ofs, bl_len);
        part_num += 1;
        len_sent += bl_len;
      }

      // 客户端返回错误时停止，不再缓存本次数据。
      if (r < 0) {
        ldpp_dout(dpp, 20) << __func__ << ": error returned is: " << r << dendl;
        return r;
      }
    }
  }

  //Accumulating data from backend store into rgw_max_chunk_size sized chunks and then writing to cache
  // 禁止回填只影响以下缓存操作，不撤销已经交付的字节。
  if (write_to_cache) {
    Attrs attrs; // empty attrs for cache sets
    std::string version = source->get_object_version();
    std::string prefix = source->get_prefix();
    std::string dest_prefix;

    rgw::d4n::CacheBlock block, dest_block;
    rgw::d4n::BlockDirectory* blockDir = source->driver->get_block_dir();
    auto policy = filter->get_policy_driver()->get_cache_policy();
    auto cache_driver = filter->get_cache_driver();
    // 源目录取对象 OID 和桶 ID，回源正文按干净块处理。
    block.cacheObj.objName = source->get_key().get_oid();
    block.cacheObj.bucketName = source->get_bucket()->get_bucket_id();
    std::stringstream s;
    block.cacheObj.creationTime = std::to_string(ceph::real_clock::to_double(source->get_mtime()));
    bool dirty = false; //Reading from the backend, data is clean

    // 复制时另建目标块描述，键使用目标自己的版本。
    if (source->dest_object && source->dest_bucket) {
      D4NFilterObject* d4n_dest_object = dynamic_cast<D4NFilterObject*>(source->dest_object);
      std::string dest_version = d4n_dest_object->get_object_version();
      dest_prefix = get_cache_block_prefix(source->dest_object, dest_version);
      dest_block.cacheObj.hostsList.insert(dpp->get_cct()->_conf->rgw_d4n_local_rgw_address);
      dest_block.cacheObj.objName = source->dest_object->get_key().get_oid();
      dest_block.cacheObj.bucketName = source->dest_object->get_bucket()->get_bucket_id();
      //dest_block.cacheObj.creationTime = std::to_string(ceph::real_clock::to_time_t(source->get_mtime()));
      // 此回源分支将目标块也标为干净，与本地命中复制路径不同。
      dest_block.cacheObj.dirty = false;
      dest_block.version = dest_version;
    }

    ldpp_dout(dpp, 20) << __func__ << ": version stored in update method is: " << version << dendl;

    // 收尾有余量时以实际长度构造尾块，不能按最大块长补齐。
    if (bl.length() > 0 && last_part) { // if bl = bl_rem has data and this is the last part, write it to cache
      std::string oid = get_key_in_cache(prefix, std::to_string(adjusted_start_ofs), std::to_string(bl_len));
      // 本地已有相同键则跳过源块回填。
      if (!policy->exist_key(oid)) {
        block.blockID = adjusted_start_ofs;
        block.size = bl.length();

        // 按尾块字节数腾出空间，失败只放弃本次回填。
        auto ret = policy->eviction(dpp, block.size, *y);
        if (ret == 0) {
          // 写入余量成功后才登记策略和待发布的源块。
          ret = cache_driver->put(dpp, oid, bl, bl.length(), attrs, *y);
          if (ret == 0) {
            std::string objEtag = "";
            // 策略保存实际末块长度，使后续范围读能精确查键。
            policy->update(dpp, oid, adjusted_start_ofs, bl.length(), version, dirty, rgw::d4n::RefCount::NOOP, *y);
            blocks.emplace_back(block);
          } else {
            ldpp_dout(dpp, 10) << "D4NFilterObject::D4NFilterReadOp::D4NFilterGetCB::" << __func__ << "(): put() to cache backend failed, ret=" << ret << dendl;
          }
        } //end-if ret == 0
      } //end-if exist_key
      // 即使源尾块已存在，复制目标仍要单独写一份。
      if (source->dest_object && source->dest_bucket) {
        D4NFilterObject* d4n_dest_object = dynamic_cast<D4NFilterObject*>(source->dest_object);
        std::string dest_version = d4n_dest_object->get_object_version();
        std::string dest_oid = get_key_in_cache(dest_prefix, std::to_string(adjusted_start_ofs), std::to_string(bl_len));
        dest_block.blockID = adjusted_start_ofs;
        dest_block.size = bl.length();
        // 为目标尾块独立申请空间。
        auto ret = policy->eviction(dpp, dest_block.size, *y);
        if (ret == 0) {
          // 按目标键写入同一段尾部数据。
          ret = cache_driver->put(dpp, dest_oid, bl, bl.length(), attrs, *y);
          if (ret == 0) {
            // 目标写成功后才加入目标目录批次。
            policy->update(dpp, dest_oid, adjusted_start_ofs, bl.length(), dest_version, dirty, rgw::d4n::RefCount::NOOP, *y);
            dest_blocks.emplace_back(dest_block);
          }
        }
      }
    // 正好一个满块且无前次余量时可以直接写入。
    } else if (bl.length() == rgw_max_chunk_size && bl_rem.length() == 0) { // if bl is the same size as rgw_max_chunk_size, write it to cache
      std::string oid = get_key_in_cache(prefix, std::to_string(adjusted_start_ofs), std::to_string(bl_len));
      block.blockID = adjusted_start_ofs;
      block.size = bl.length();
      // 命中已有源键时无需覆盖这块干净数据。
      if (!policy->exist_key(oid)) {
        // 整块按自身字节数申请可用空间。
        auto ret = policy->eviction(dpp, block.size, *y);
        if (ret == 0) {
          // 直接写当前缓冲，无需拼接。
          ret = cache_driver->put(dpp, oid, bl, bl.length(), attrs, *y);
          if (ret == 0) {
            // 本地成功才记录访问策略并暂存源目录项。
            policy->update(dpp, oid, adjusted_start_ofs, bl.length(), version, dirty, rgw::d4n::RefCount::NOOP, *y);
            blocks.emplace_back(block);
          } else {
            ldpp_dout(dpp, 10) << "D4NFilterObject::D4NFilterReadOp::D4NFilterGetCB::" << __func__ << "(): put() to cache backend failed, ret=" << ret << dendl;
          }
        }
      }
      // 复制的满块沿用同一字节位置，另取目标版本。
      if (source->dest_object && source->dest_bucket) {
        D4NFilterObject* d4n_dest_object = dynamic_cast<D4NFilterObject*>(source->dest_object);
        std::string dest_version = d4n_dest_object->get_object_version();
        std::string dest_oid = get_key_in_cache(dest_prefix, std::to_string(adjusted_start_ofs), std::to_string(bl_len));
        dest_block.blockID = adjusted_start_ofs;
        dest_block.size = bl.length();
        // 按目标块长度独立执行淘汰判断。
        auto ret = policy->eviction(dpp, dest_block.size, *y);
        if (ret == 0) {
          // 目标文件写入失败时不把它放入目录批次。
          ret = cache_driver->put(dpp, dest_oid, bl, bl.length(), attrs, *y);
          if (ret == 0) {
            // 登记目标键和版本，留待最后统一写目录。
            policy->update(dpp, dest_oid, adjusted_start_ofs, bl.length(), dest_version, dirty, rgw::d4n::RefCount::NOOP, *y);
            dest_blocks.emplace_back(dest_block);
          }
        }
      }
      // 不论回填是否成功，下一段对象偏移都要前进。
      adjusted_start_ofs += bl_len;
    } else { //copy data from incoming bl to bl_rem till it is rgw_max_chunk_size, and then write it to cache
      // 片段跨越缓存块时，先计算旧余量还能容纳多少字节。
      uint64_t rem_space = rgw_max_chunk_size - bl_rem.length();
      uint64_t len_to_copy = rem_space > bl.length() ? bl.length() : rem_space;
      bufferlist bl_copy;

      // 从输入头部移出能填入当前块的部分，剩余内容仍在原缓冲。
      bl.splice(0, len_to_copy, &bl_copy);
      // 接管移出的片段，未满时留待后续回调继续拼接。
      bl_rem.claim_append(bl_copy);

      // 凑满一个块才按固定边界写入，避免把回调边界当作块边界。
      if (bl_rem.length() == rgw_max_chunk_size) {
        std::string oid = prefix + CACHE_DELIM + std::to_string(adjusted_start_ofs) + CACHE_DELIM + std::to_string(bl_rem.length());
          // 已存在的源块可复用，复制目标仍独立处理。
          if (!policy->exist_key(oid)) {
          block.blockID = adjusted_start_ofs;
          block.size = bl_rem.length();
          
          // 使用拼满后的长度申请空间。
          auto ret = policy->eviction(dpp, block.size, *y);
          if (ret == 0) {
            // 写的是累积缓冲，原输入中可能还有下一块的开头。
            ret = cache_driver->put(dpp, oid, bl_rem, bl_rem.length(), attrs, *y);
            if (ret == 0) {
              // 只把成功写入的拼接块纳入源目录批次。
              policy->update(dpp, oid, adjusted_start_ofs, bl_rem.length(), version, dirty, rgw::d4n::RefCount::NOOP, *y);
              blocks.emplace_back(block);
            } else {
              ldpp_dout(dpp, 0) << "D4NFilterObject::D4NFilterReadOp::D4NFilterGetCB::" << __func__ << "(): put() to cache backend failed, ret=" << ret << dendl;
            }
          } else {
            ldpp_dout(dpp, 0) << "D4N Filter: " << __func__ << " An error occurred during eviction, ret=" << ret << dendl;
          }
        }

        // 复制需要在清空累积缓冲之前写目标副本。
        if (source->dest_object && source->dest_bucket) {
          D4NFilterObject* d4n_dest_object = dynamic_cast<D4NFilterObject*>(source->dest_object);
          std::string dest_version = d4n_dest_object->get_object_version();
          std::string dest_oid = dest_prefix + CACHE_DELIM + std::to_string(adjusted_start_ofs) + CACHE_DELIM + std::to_string(bl_rem.length());
          dest_block.blockID = adjusted_start_ofs;
          dest_block.size = bl_rem.length();
          // 为拼接后的目标块检查空间。
          auto ret = policy->eviction(dpp, dest_block.size, *y);
          if (ret == 0) {
            // 目标与源共享本次拼接的内容，分别按各自的键保存。
            ret = cache_driver->put(dpp, dest_oid, bl_rem, bl_rem.length(), attrs, *y);
            if (ret == 0) {
              // 更新目标策略后暂存对应目录项。
              policy->update(dpp, dest_oid, adjusted_start_ofs, bl_rem.length(), dest_version, dirty, rgw::d4n::RefCount::NOOP, *y);
              dest_blocks.emplace_back(dest_block);
            }
          }
        }
        // 按已拼满的长度推进对象偏移，把未使用的输入留作新余量。
        adjusted_start_ofs += bl_rem.length();
        bl_rem.clear();
        bl_rem = std::move(bl);
      }//bl_rem.length()
    }
    // 最后一次回调集中发布此前积累的目录项。
    if (last_part) {
      // 先批量取已有位置，读取失败只记录，仍尝试写入。
      auto ret = blockDir->get(dpp, blocks, *y);
      if (ret < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterWriter::" << __func__ << "(): BlockDirectory pipelined get() method failed, ret=" << ret << dendl;
      }

      // 为每个源块补上本机地址、干净状态和本次读取版本。
      for (auto& block : blocks) {
        block.cacheObj.dirty = false;
        block.cacheObj.hostsList.insert(dpp->get_cct()->_conf->rgw_d4n_local_rgw_address);
        block.version = version;
      }
      // 源目录更新错误不改变已向客户端交付的数据结果。
      if ((ret = blockDir->set(dpp, blocks, *y)) < 0) {
        ldpp_dout(dpp, 10) << "D4NFilterWriter::" << __func__ << "(): BlockDirectory pipelined set() method failed, ret=" << ret << dendl;
      }
      if (source->dest_object && source->dest_bucket) {
        // 复制目标另批写入，目录错误同样不会在此回滚文件。
        if ((ret = blockDir->set(dpp, dest_blocks, *y)) < 0) {
          ldpp_dout(dpp, 10) << "D4NFilterWriter::" << __func__ << "(): BlockDirectory pipelined set() method for dest blocks failed, ret=" << ret << dendl;
        }
      }
    }// if last_part
  }//if write_to_cache

  /* Clean-up:
  1. do we need to clean up keys belonging to older versions (the last blocks), in case the size of newer version is different
  2. do we need to revert the cache ops, in case the directory ops fail
  */

  return 0;
}

// 先按缓存头区分普通缺失、删除标记和可读内容，再选择删除范围。
int D4NFilterObject::D4NFilterDeleteOp::delete_obj(const DoutPrefixProvider* dpp,
                                                   optional_yield y, uint32_t flags)
{
  // TODO: Send delete request to cache nodes with remote copies

  rgw::sal::Attrs attrs;
  std::string head_oid_in_cache;
  rgw::d4n::CacheBlock block;
  int ret = -1;
  bool cache_request = source->cache_request;

  /* check_head_exists_in_cache_get_oid also returns false if the head object is in the cache, but is a delete marker.
     As a result, the below check guarantees the head object is not in the cache. */
  // 查头返回假还可能代表删除标记，只有排除标记后才按缺失处理。
  if (!source->check_head_exists_in_cache_get_oid(dpp, head_oid_in_cache, attrs, block, y) && !block.deleteMarker) {
    /* for a dirty object, if the first call is a simple delete after versioning is enabled, the call will go to the backend store and create a delete marker there
       since no object with source->get_name() will be found in the cache (and this is correct) */
    // 仅缓存请求未定位到头时不删除后端版本。
    if (cache_request) {
      return -ENOENT;
    }
    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): head object not found; calling next->delete_obj" << dendl;
    // 将删除条件交给下层，连同返回码带回版本和标记结果。
    next->params = params;
    ret = next->delete_obj(dpp, y, flags);
    result = next->result;
    return ret;
  } else {
    // 头的脏状态决定该版本是否仍等待回写。
    bool objDirty = block.cacheObj.dirty;
    auto blockDir = source->driver->get_block_dir();
    auto objDir = source->driver->get_obj_dir();
    auto bucketDir = source->driver->get_bucket_dir();
    std::string version = source->get_object_version();
    std::string objName = source->get_name();
    // special handling for name starting with '_'
    // 与最新头写入时一样转义首字符，供后续识别普通删除。
    if (objName[0] == '_') {
      objName = "_" + source->get_name();
    }

    // 普通删除脏内容时先尝试阻止后台把它再次写入。
    if (objDirty && !cache_request) { // head object dirty flag represents object dirty flag
      //for versioned buckets, for a simple delete we need to create a delete marker (and not invalidate/delete any object)
      // 此处比较目录名与原始名字，版本桶的同名最新头留给删除标记路径。
      if (!source->get_bucket()->versioned() || (block.cacheObj.objName != source->get_name())) {
        ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): calling invalidate_dirty_object for: " << head_oid_in_cache << dendl;
        // 已在回写的任务要等到移出队列，等待期间释放清理锁，返回假后按干净对象继续删除。
        if (!source->driver->get_policy_driver()->get_cache_policy()->invalidate_dirty_object(dpp, head_oid_in_cache)) {
          objDirty = false;
        }
      }
    }

    // Versioned buckets - this will delete the head object indexed by version-id (even null) and latest en
    // 曾启用过版本控制的桶即使当前暂停，也要处理实例头。
    if (source->get_bucket()->versioned()) {
        /* 1. clean objects - no latest head entry as latest entry to be retrieved from backend now
           hence delete only versioned head object */
        // 干净对象的最新版本由后端决定，优先移除本地实例索引。
        if (!objDirty) {
          if (source->have_instance()) {
            // 指定实例时删除对应头，目录错误直接终止。
            if ((ret = blockDir->del(dpp, &block, y)) < 0) {
              ldpp_dout(dpp, 0) << "Failed to delete head object in block directory for: " << block.cacheObj.objName << ", ret=" << ret << dendl; 
              return ret;
            }
            // 仅缓存删除还要同步删除实际头文件。
            if (cache_request) {
			  if ((ret = source->delete_cache_entry(dpp, get_cache_block_prefix(source, version), y)) < 0) {
				return ret;
			  }
            }
          }
          /* if versioning is suspended, we might have a latest head entry created from when bucket was non-versioned
             don't return error as that could already be deleted by set_head_obj_dir_entry */
          // 暂停版本控制时可能留下旧最新别名，清除此项失败只记录。
          if (!source->get_bucket()->versioning_enabled()) {
            block.cacheObj.objName = objName;
            if ((ret = blockDir->del(dpp, &block, y)) < 0) {
              ldpp_dout(dpp, 0) << "Failed to delete head object in block directory for: " << block.cacheObj.objName << ", ret=" << ret << dendl;
            }
            // 缓存专用请求再按查头得到的实际键清理分区。
            if (cache_request) {
			  if ((ret = source->delete_cache_entry(dpp, head_oid_in_cache, y)) < 0) {
				return ret;
			  }
            }
          }
        } else if (objDirty) { //2. dirty objects - 1. add delete marker for simple request 2. delete version if given and correctly promote latest version if needed
          // 脏版本需要区分新建删除标记与彻底移除某个实例。
          bool transaction_success = false;
          //add watch on latest entry, as it can be modified by a put or another del
          rgw::d4n::CacheBlock latest_block = block;
          latest_block.cacheObj.objName = objName;
          // 最多重读三次最新头，此处没有执行 WATCH 来排除并发覆盖。
          int retry = 3;
          while(retry) {
            retry--;
            //get latest entry
            // 每轮重读最新头，本函数没有跨读取和修改持有目录锁。
            ret = blockDir->get(dpp, &latest_block, y);
            if (ret < 0) {
              ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to get latest entry in block directory for: " << latest_block.cacheObj.objName << ", ret=" << ret << dendl;
              return ret;
            }
            //simple delete request with no version id - create a delete marker
            // 根据命中的目录名是否为最新别名识别未指定实例的删除。
            if (block.cacheObj.objName == objName) {
              /* we are checking for latest_block and not block because latest_block has the most updated value of latest hash entry
                 if existing latest entry is already a delete marker, do not create a new one and simply return */
              // 最新头已是删除标记时直接成功，避免重复生成标记。
              if (!latest_block.deleteMarker) {
                // 创建零长度脏头并交给回写策略，原版本内容仍保留。
                ret = source->create_delete_marker(dpp, y);
                if (ret < 0) {
                  ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to create a delete marker for: " << block.cacheObj.objName << ", ret=" << ret << dendl;
                  //ERR_INTERNAL_ERROR is returned when exec_responses are empty which means the watched key has been modified, hence retry
                  // 仅该错误码触发重读，建标记路径并未检查空的执行响应来判定冲突。
                  if (ret == -ERR_INTERNAL_ERROR) {
                    continue;
                  } else {
                    return ret;
                  }
                }
                if (ret >= 0) {
                  // 将新标记的实例号带给调用者，至此无需清理旧正文。
                  result.delete_marker = true;
                  result.version_id = source->get_instance();
                  transaction_success = true;
                  return 0;
                }
              }
              // 已有删除标记时没有在这里重新填写结果字段。
              transaction_success = true;
              return 0;
            } else { //not a simple request, delete version requested
              //get latest entry ret is 0
              if (ret == 0) {
                // 指定版本删除以桶和转义名字定位版本集合。
                rgw::d4n::CacheObj dir_obj = rgw::d4n::CacheObj{
                  .objName = objName,
                  .bucketName = source->get_bucket()->get_bucket_id(),
                };
                //check if version to be deleted is the same as latest version
                // 仅删除当前最新版本时需要选择新的最新头。
                if (latest_block.version == block.version) {
                  std::vector<std::string> members;
                  //get the second latest version
                  // 倒序取前两项，第二项是待提升的候选实例。
                  ret = objDir->zrevrange(dpp, &dir_obj, std::to_string(0), std::to_string(1), members, y);
                  if (ret < 0) {
                    ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to get the second latest version for: " << dir_obj.objName << ", ret=" << ret << dendl;
                    return ret;
                  }
                  //if there is a second latest version
                  // 存在候选时先读其完整头，再改名写入最新入口。
                  if (members.size() == 2) {
                    rgw::d4n::CacheBlock version_block = latest_block;
                    version_block.cacheObj.objName = "_:" + members[1] + "_" + source->get_name();
                    //get versioned entry
                    // 候选头读取失败在此返回成功，后续实例清理也被跳过。
                    ret = blockDir->get(dpp, &version_block, y);
                    if (ret < 0) {
                      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to get the versioned entry for: " << version_block.cacheObj.objName << ", ret=" << ret << dendl;
                      return 0;
                    }
                    //set versioned entry as the latest entry
                    // 保留候选版本及元数据，只将目录键换成最新别名。
                    version_block.cacheObj.objName = latest_block.cacheObj.objName;
                    ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): INFO: promoting latest version entry to version: " << version_block.version << ", ret=" << ret << dendl;
                    // 写最新头失败同样提前返回零，不能据此断言旧版本已清除。
                    ret = blockDir->set(dpp, &version_block, y);
                    if (ret < 0) {
                      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to set new latest entry for: " << version_block.cacheObj.objName << ", ret=" << ret << dendl;
                      return 0;
                    }
                  } else { // there are no more versions left
                    //delete latest block entry
                    // 没有可提升版本时移除普通读使用的最新头。
                    ret = blockDir->del(dpp, &latest_block, y);
                    if (ret < 0) {
                      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to delete latest entry in block directory, when it is the same as version requested, for: " << block.cacheObj.objName << ", ret=" << ret << dendl;
                      return ret;
                    }
                    //delete entry from ordered set of objects
                    // 同时从桶的名字集合移除，防止列举继续选中该名字。
                    ret = bucketDir->zrem(dpp, source->get_bucket()->get_bucket_id(), source->get_name(), y);
                    if (ret < 0) {
                      ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to Queue zrem request in bucket directory for: " << source->get_name() << ", ret=" << ret << dendl;
                      return ret;
                    }
					// 仅缓存路径在已有后缀的头键上再追加零偏移与零长度。
					if (cache_request) {
					  std::string req_oid_in_cache = get_key_in_cache(head_oid_in_cache + "#0#0", std::to_string(0), std::to_string(0));
					  if ((ret = source->delete_cache_entry(dpp, req_oid_in_cache, y)) < 0) {
						return ret;
					  }
					}
                  }
                } //end-if latest_block.version == block.version
                //delete versioned entry (handles delete markers also)
                // 版本头可能已被并发删除，此处容忍缺失。
                if ((ret = blockDir->del(dpp, &block, y)) < 0 && ret != -ENOENT) {
                  ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to delete head object in block directory for: " << block.cacheObj.objName << ", ret=" << ret << dendl;
                  return ret;
                }
                //delete entry from ordered set of versions
                // 版本集合按请求实例删除成员，区别于外层保留的正文缓存版本。
                std::string version = source->get_instance();
                ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): Version to be deleted is: " << version << dendl;
                // 删除集合成员失败时不撤销已完成的最新头变更。
                ret = objDir->zrem(dpp, &dir_obj, version, y);
                if (ret < 0) {
                  ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to Queue zrem request in object directory for: " << source->get_name() << ", ret=" << ret << dendl;
                  return ret;
                }
                if (ret < 0) {
                  ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to execute exec in block directory: " << "ret= " << ret << dendl;
                  return ret;
                }
				// 缓存专用删除再用当前实例和零范围构造清理键。
				if (cache_request) {
				  std::string req_oid_in_cache = get_key_in_cache(get_cache_block_prefix(source, version), std::to_string(0), std::to_string(0));
				  if ((ret = source->delete_cache_entry(dpp, req_oid_in_cache, y)) < 0) {
					return ret;
				  }
				}
                // 返回被删实例及它是否为删除标记。
                result.delete_marker = block.deleteMarker;
                result.version_id = version;
                //success, hence break from loop
                transaction_success = true;
                break;
              }
            } //end-else (simple request)
          } //end-while retry
          // 重试次数耗尽仍未完成时上报内部错误。
          if (!transaction_success) {
            ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Redis transaction failed after retrying! " << dendl;
            return -ERR_INTERNAL_ERROR;
          }
        } //end-if objDirty
    } //end-if versioned buckets

    /* Non-versioned buckets - we will delete the latest entry and the "null" entry
       dirty objects - delete "null" entry from ordered set also */
    // 未版本化桶的普通头和 null 头都指向同一对象。
    if (!source->get_bucket()->versioned()) {
      //explore redis pipelining to send the two 'DEL' commands together in a single request
      // 先删请求命中的目录头，失败就停止。
      ret = blockDir->del(dpp, &block, y);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to Queue delete head object op in block directory for: " << block.cacheObj.objName << ", ret=" << ret << dendl;
        return ret;
      }
      // 缓存专用请求还会按实际头键内联删除内容。
      if (cache_request) {
		if ((ret = source->delete_cache_entry(dpp, head_oid_in_cache, y)) < 0) {
		  return ret;
		}
      }
      //if we get request for latest head entry, delete the null block and vice versa
      // 根据已删的名字切换到另一种别名。
      if (block.cacheObj.objName == objName) {
        block.cacheObj.objName = "_:null_" + source->get_name();
      } else {
        block.cacheObj.objName = source->get_name();
      }
      // 第二次删除失败时第一个别名已被移除。
      ret = blockDir->del(dpp, &block, y);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to Queue delete head object in block directory for: " << block.cacheObj.objName << ", ret=" << ret << dendl;
        return ret;
      }
      //dirty objects - delete from ordered set of versions and objects
      // 脏对象还登记在两种列举集合中，需分别移除。
      if (objDirty) {
        rgw::d4n::CacheObj dir_obj = rgw::d4n::CacheObj{
          .objName = source->get_name(),
          .bucketName = source->get_bucket()->get_bucket_id(),
        };
        //delete entry from ordered set of object versions
        // 未版本化对象的版本集合成员固定为 null。
        ret = objDir->zrem(dpp, &dir_obj, "null", y);
        if (ret < 0) {
          ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to Queue zrem request in object directory for: " << source->get_name() << ", ret=" << ret << dendl;
          return ret;
        }
        //delete entry from ordered set of objects
        // 从桶目录撤下名字，后续列表不再由这条缓存记录补入。
        ret = bucketDir->zrem(dpp, source->get_bucket()->get_bucket_id(), source->get_name(), y);
        if (ret < 0) {
          ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to Queue zrem request in bucket directory for: " << source->get_name() << ", ret=" << ret << dendl;
          return ret;
        }
      }
    } //end-if non-versioned buckets

    int size;
    // 脏对象可能尚未回源，正文范围只能从缓存头的长度字段取得。
    if (objDirty) {
      std::string size_str;

      // 缺少长度时返回参数错误，此前的目录修改已发生。
      if (attrs.find(RGW_CACHE_ATTR_OBJECT_SIZE) != attrs.end()) {
        size_str = attrs.find(RGW_CACHE_ATTR_OBJECT_SIZE)->second.to_str();
      } else {
        ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to retrieve size for for: " << block.cacheObj.objName << ", ret=" << ret << dendl;
        return -EINVAL;
      }
      // 这里按有符号整数解析字节数，超出范围的转换异常未在此捕获。
      size = stoi(size_str);
    } else { //for clean objects
      // 干净对象取当前源句柄记录的正文长度。
      size = this->source->get_size();
    }
    ldpp_dout(dpp, 20) << "D4NFilterObject::" << __func__ << "(): Size of object is: " << size << dendl;

    /* delete data blocks directory entries, when,
       1. object is clean, bucket is versioned and there is an instance in the request
       2. object is clean, bucket is non-versioned
       3. object is dirty - delete blocks in cache also except for delete markers */
    // 干净版本桶的普通删除保留历史块，脏删除标记也没有正文要删。
    if ((!objDirty && source->get_bucket()->versioned() && source->have_instance()) ||
        (!objDirty && !source->get_bucket()->versioned()) ||
        (objDirty && !block.deleteMarker)) {
        off_t lst = size;
        off_t fst = 0;

      // 逐块清除目录，末块按剩余字节数定位。
      do { // loop through the data blocks
        std::string prefix = get_cache_block_prefix(source, version);
        // 零长度内容不需要访问正文目录。
        if (fst >= lst) {
          break;
        }
        //data blocks have cacheObj.objName set to oid always
        // 正文键使用实际 OID，不能沿用最新头的别名。
        block.cacheObj.objName = source->get_oid();
        off_t cur_size = std::min<off_t>(fst + dpp->get_cct()->_conf->rgw_max_chunk_size, lst);
        off_t cur_len = cur_size - fst;
        block.blockID = static_cast<uint64_t>(fst);
        block.size = static_cast<uint64_t>(cur_len);

          // 先查块记录，缺失时按本次计算的长度跳到下一块。
          if ((ret = blockDir->get(dpp, &block, y)) < 0) {
            if (ret == -ENOENT) {
              ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): Directory entry for: " << source->get_oid() << " blockid: " << fst << " block size: " << cur_len << " does not exist; continuing" << dendl;
              fst += cur_len;
              if (fst >= lst) {
                break;
              }
              continue;
            // 其他目录错误立即终止，已删的头不会自动恢复。
            } else {
              ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): Failed to retrieve directory entry for: " << source->get_oid() << " blockid: " << fst << " block size: " << cur_len << ", ret=" << ret << dendl;
              return ret;
            }
          }

          // 若查到后又被删，直接重试同一偏移，下一轮查缺才会推进。
          if ((ret = blockDir->del(dpp, &block, y)) == -ENOENT) { 
            continue;
          } else if (ret < 0) {
            ldpp_dout(dpp, 0) << "D4NFilterObject::" << __func__ << "(): Failed to delete directory entry for: " << source->get_name() << " blockid: " << fst << " block size: " << cur_len << ", ret=" << ret << dendl;
            return ret;
          }

	    // 本地文件键采用外层保存的缓存版本和目录返回的块范围。
	    std::string req_oid_in_cache = get_key_in_cache(get_cache_block_prefix(source, version), std::to_string(block.blockID), std::to_string(block.size));
		// 只有缓存专用路径在此直接删除正文文件和策略项。
		if (cache_request) {
		  if ((ret = source->delete_cache_entry(dpp, req_oid_in_cache, y)) < 0) {
			return ret;
		  }
		}
        // 成功处理一个块后才按该块长度推进。
        fst += cur_len;
      } while (fst < lst);
    }

    // 干净对象可能仍有后端内容，普通请求还需下层完成删除。
    if (!objDirty) {
      // 仅缓存请求到此为止，保留下层对象。
      if (cache_request) {
        return 0;
      }
      // 透传下层删除条件并带回实际版本结果。
      next->params = params;
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): object is not dirty; calling next->delete_obj" << dendl;
      ret = next->delete_obj(dpp, y, flags);
      result = next->result;
      return ret;
    }
    // 仍按脏对象处理时在本层结束，不再同步调用后端删除。
    return 0;
  }
}

// 在接收正文前固定写入路径，并为可能的覆盖保留旧头键。
int D4NFilterWriter::prepare(optional_yield y) 
{
  // 整个写入器沿用这次读取的开关，避免流式写入途中切换去向。
  d4n_writecache = g_conf()->d4n_writecache_enabled;

  if (!d4n_writecache) {
    // 禁用写缓存时无法满足仅缓存写入，拒绝转写后端。
    if (object->is_cache_request()) {
      return -EINVAL;
    }
    ldpp_dout(dpp, 0) << "D4NFilterWriter::" << __func__ << "(): calling next->prepare" << dendl;
    // 普通直写由下层准备，本层只在完成时缓存头。
    return next->prepare(y);
  } else {
    //for non-versioned buckets or version suspended buckets, we need to delete the older dirty blocks of the object from the cache as dirty blocks do not get evicted
    // 未版本化或暂停版本控制的覆盖可能替换旧脏内容。
    if (!object->get_bucket()->versioned() || (object->get_bucket()->versioned() && !object->get_bucket()->versioning_enabled())) {
      // 暂停时先按 null 别名查旧头，避免误取其他历史版本。
      if (object->get_bucket()->versioned() && !object->get_bucket()->versioning_enabled()) {
        object->set_instance("null");
      }
      rgw::d4n::CacheBlock block;
      rgw::sal::Attrs attrs;
      // 查找会写出旧头键，此处尚不使旧对象失效。
      if (object->check_head_exists_in_cache_get_oid(dpp, prev_oid_in_cache, attrs, block, y)) {
        ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << "(): found in cache, prev_oid_in_cache=" << prev_oid_in_cache << dendl;
      }
      // 清掉探测用的实例，下面再确定本次写入的版本。
      object->clear_instance();
    }
  }

  std::string version;
  // 没有已有实例时给新内容生成独立缓存键。
  if (!object->have_instance()) {
    // 即使对外实例是 null，内部仍使用下方生成的随机版本。
    if (object->get_bucket()->versioned() && !object->get_bucket()->versioning_enabled()) { //if versioning is suspended
      object->set_instance("null");
    }
    char buf[OBJ_INSTANCE_LEN + 1];
    // 为同名覆盖隔离新旧正文，旧键留到新头发布后再处理。
    gen_rand_alphanumeric_no_underscore(dpp->get_cct(), buf, OBJ_INSTANCE_LEN);
    version = buf; // using gen_rand_alphanumeric_no_underscore for the time being
    ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << "(): generating version: " << version << dendl;
  } else {
    ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << "(): version is: " << object->get_instance() << dendl;
    // 已有版本实例时沿用该标识。
    version = object->get_instance();
  }
  // 对象供流式写块取版本，写入器另存一份供条件检查后恢复。
  object->set_object_version(version);
  this->version = version;

  return 0;
}

// 每次按传入偏移和实际缓冲长度处理一段正文，此处不发布对象名。
int D4NFilterWriter::process(bufferlist&& data, uint64_t offset)
{
    // 保留本地写所需的缓冲视图，偏移和长度均以字节计。
    bufferlist bl = data;
    off_t bl_len = bl.length();
    off_t ofs = offset;
    bool dirty;

    // 同一次写入的各段使用准备阶段选择的版本前缀。
    std::string version = object->get_object_version();
    std::string prefix = get_cache_block_prefix(obj, version);

    int ret = 0;

    if (!d4n_writecache) {
      // 关闭写缓存时仍拒绝仅缓存请求。
      if (object->is_cache_request()) {
		return -EINVAL;
      }
      ldpp_dout(dpp, 10) << "D4NFilterWriter::" << __func__ << "(): calling next process" << dendl;
      // 将缓冲所有权和原始偏移交给下层，空缓冲也原样转发。
      return next->process(std::move(data), offset);
    } else {
      rgw::sal::Attrs attrs;
      // 本地键使用本次输入的实际边界，完成阶段会按配置块长另算目录范围。
      std::string oid = prefix + CACHE_DELIM + std::to_string(ofs);
      std::string oid_in_cache = oid + CACHE_DELIM + std::to_string(bl_len);
      // 普通写需要回写后端，仅缓存分支这里没有给局部脏标志赋值。
      if (!object->is_cache_request()) {
	dirty = true;
      }
      // 按本段字节数申请空间，淘汰失败会跳过写入并走到末尾返回零。
      ret = driver->get_policy_driver()->get_cache_policy()->eviction(dpp, bl.length(), y);
      if (ret == 0) {     
        // 空缓冲为流结束信号，不新建零长度正文文件。
        if (bl.length() > 0) {          
          ldpp_dout(dpp, 10) << "D4NFilterWriter::" << __func__ << "(): oid_in_cache is: " << oid_in_cache << dendl;
          // SSD 写通过协程让出或阻塞等待完成，失败原样返回 ec.value()，正值不会触发上层的负值检查。
          ret = driver->get_cache_driver()->put(dpp, oid_in_cache, bl, bl.length(), attrs, y);
          if (ret == 0) {
	    if (!object->is_cache_request()) {
	      dirty = true;
	    }
	    if (!object->is_cache_request()) {
              // 普通写另存脏属性，供缓存恢复时识别未回写内容。
              ret = driver->get_cache_driver()->set_attr(dpp, oid_in_cache, RGW_CACHE_ATTR_DIRTY, "1", y);
	      // 只有属性写成功才登记策略，失败在本函数末尾未上报。
	      if (ret == 0) {
		driver->get_policy_driver()->get_cache_policy()->update(dpp, oid_in_cache, ofs, bl.length(), version, dirty, rgw::d4n::RefCount::NOOP, y);
	      }
            } else {
	      // 此分支传入的局部 dirty 尚未初始化，不能假定它为假。
	      driver->get_policy_driver()->get_cache_policy()->update(dpp, oid_in_cache, ofs, bl.length(), version, dirty, rgw::d4n::RefCount::NOOP, y);
            }
          } else {
            ldpp_dout(dpp, 0) << "D4NFilterWriter::" << __func__ << "(): ERROR: writing data to the cache failed, ret=" << ret << dendl;
            return ret;
          }
        }
      }
    } 
    // 此处成功只结束本段处理，尚未写头、登记名字或完成后端写入。
    return 0;
}

// 完成普通原子写，直写先提交下层，写缓存则发布目录并移交回写。
int D4NFilterWriter::complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags)
{
  bool dirty = false;
  std::unordered_set<std::string> hostsList = {};
  std::string objEtag = etag;
  // 读取旧属性可能覆盖新长度和实例，先保存本次请求的值。
  auto size = object->get_size();
  std::string instance;
  if (object->have_instance()) {
    instance = object->get_instance();
  }
  int ret;
  
  /* for cache coherence, we are going to cache the head even in case when read-only cache is enabled, just that
     the head will not be marked dirty and the entire object will written to backend store also. In case write-back
     cache is enabled, the head will be cached as dirty. */
  // 写缓存路径不调用下层完成接口，在本层检查写入条件。
  if (d4n_writecache) {
    // 即使没有条件头也会按当前实例查属性，版本开启时该实例可能已是本次新分配的版本。
    auto ret = object->get_obj_attrs(y, dpp);
    if (if_match) {
      // 通配匹配只在明确不存在时失败，其他查询错误未在此统一返回。
      if (strcmp(if_match, "*") == 0) {
        if (ret == -ENOENT) {
          // 尝试按当前对象大小清理新版本块，忽略清理返回值并报告条件失败。
          object->delete_data_block_cache_entries(dpp, y, this->version, true);
          return -ERR_PRECONDITION_FAILED;
        }
      } else {
        rgw::sal::Attrs attrs = object->get_attrs();
        bufferlist bl;
        // 指定标签时从旧属性取值，缺失也视为条件失败。
        auto iter = attrs.find(RGW_ATTR_ETAG);
        if (iter == attrs.end()) {
          object->delete_data_block_cache_entries(dpp, y, this->version, true);
          return -ERR_PRECONDITION_FAILED;
        } else {
          bl = iter->second;
        }
        // 按旧标签长度比较，不匹配时若已读回旧对象大小，清理范围可能与新正文不符。
        if (strncmp(if_match, bl.c_str(), bl.length()) != 0) {
          object->delete_data_block_cache_entries(dpp, y, this->version, true);
          return -ERR_PRECONDITION_FAILED;
        }
      }
    }
    // 排除条件复用同一次查询结果，不在两次条件检查之间重新读头。
    if (if_nomatch) {
      if (strcmp(if_nomatch, "*") == 0) {
        // 通配排除要求明确返回不存在，其他结果均拒绝写入。
        if (ret != -ENOENT) {
          object->delete_data_block_cache_entries(dpp, y, this->version, true);
          return -ERR_PRECONDITION_FAILED;
        }
      } else {
        rgw::sal::Attrs attrs = object->get_attrs();
        bufferlist bl;
        auto iter = attrs.find(RGW_ATTR_ETAG);
        // 指定排除标签但旧标签缺失时，这里也返回前置条件失败。
        if (iter == attrs.end()) {
          object->delete_data_block_cache_entries(dpp, y, this->version, true);
          return -ERR_PRECONDITION_FAILED;
        } else {
          bl = iter->second;
        }
        // 旧标签与排除值匹配则清理新块，不发布新头。
        if (strncmp(if_nomatch, bl.c_str(), bl.length()) == 0) {
          object->delete_data_block_cache_entries(dpp, y, this->version, true);
          return -ERR_PRECONDITION_FAILED;
        }
      }
    }
    //get_obj_attrs will override object version and size with older values, hence setting it here again
    // 条件通过后恢复新版本、实例和大小，避免按旧内容登记正文目录。
    object->set_object_version(this->version);
    object->set_instance(instance);
    object->set_obj_size(size);

    //update data block entries in directory
    // 正文目录一律标脏，仅缓存请求的头却保持干净，不会触发下面的名字登记和回写。
    ret = object->set_data_block_dir_entries(dpp, y, this->version, true);
    // 目录失败时尚未写新头，本地正文可能已经存在。
    if (ret < 0) {
      return ret;
    }

    // 只有普通写把头标为脏并加入后台队列。
    if (!object->is_cache_request()) {
      dirty = true;
    }
    ceph::real_time m_time;
    // 有输出指针时保留非零时间，零时间则填当前值。
    if (mtime) {
      if (real_clock::is_zero(*mtime)) {
        *mtime = real_clock::now();
      }
      m_time = *mtime;
    } else {
      // 未提供输出位置时仍需生成用于版本排序的时间。
      m_time = real_clock::now();
    }
    object->set_mtime(m_time);
    // 计费大小来自上层，独立于构造块范围使用的对象大小。
    object->set_accounted_size(accounted_size);
    ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << " size is: " << object->get_size() << dendl;
    // 补充加密块长度，再将对象属性保存在句柄供目录提取。
    object->set_attr_crypt_parts(dpp, y, attrs);
    object->set_attrs(attrs);
    // 给本地头追加状态字段，普通写另带脏标志。
    object->set_attrs_from_obj_state(dpp, y, attrs, dirty);
  } else {
    // 未开启写缓存时拒绝把仅缓存请求交给下层提交。
    if (object->is_cache_request()) {
      return -EINVAL;
    }
    // we need to call next->complete here so that we are able to correctly get the object state needed for caching head
    // 将条件、校验和、取消输出及日志标志传给下层完成接口。
    ret = next->complete(accounted_size, etag, mtime, set_mtime, attrs, cksum,
                            delete_at, if_match, if_nomatch, user_data, zones_trace,
                            canceled, rctx, flags);
    // 后端失败直接返回，不用未确认的状态刷新缓存头。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "D4NFilterWriter::" << __func__ << "(): writing to backend store failed, ret=" << ret << dendl;
      return ret;
    }
    /* we want to always load latest object state from store
       to avoid reading stale state in case of object overwrites. */
    // 覆盖写后强制回源，避免读到此前缓存的旧头。
    object->set_load_obj_from_store(true);
    // 此处不检查状态加载返回值，继续使用句柄中的属性。
    object->load_obj_state(dpp, y);
    attrs = object->get_attrs();
    // 用回源状态构造干净头，随后从实例或标识标签取版本。
    object->set_attrs_from_obj_state(dpp, y, attrs, dirty);

    std::string version;
    // 版本为空只记日志，仍继续构造缓存键。
    object->calculate_version(dpp, y, version, attrs);
    if (version.empty()) {
      ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): version could not be calculated." << dendl;
    }
  }

  // 两条路径在此汇合，用对象上最终选定的版本生成头键。
  std::string version = object->get_object_version();
  std::string key = get_cache_block_prefix(obj, version);

  bufferlist bl;
  //same as key, as there is no len or offset attached to head oid in cache
  ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << "(): key is: " << key << dendl;
  // 这里按属性项数请求腾出空间，失败可能发生在后端已完成之后。
  ret = driver->get_policy_driver()->get_cache_policy()->eviction(dpp, attrs.size(), y);
  if (ret == 0) {
    // 写入零长度内容和头属性，正文块已在此前处理。
    ret = driver->get_cache_driver()->put(dpp, key, bl, 0, attrs, y);
    // 即使本地写失败也会从调用者属性表中移除这些内部字段。
    attrs.erase(RGW_CACHE_ATTR_MTIME);
    attrs.erase(RGW_CACHE_ATTR_OBJECT_SIZE);
    attrs.erase(RGW_CACHE_ATTR_ACCOUNTED_SIZE);
    attrs.erase(RGW_CACHE_ATTR_EPOCH);
    attrs.erase(RGW_CACHE_ATTR_MULTIPART);
    attrs.erase(RGW_CACHE_ATTR_OBJECT_NS);
    attrs.erase(RGW_CACHE_ATTR_BUCKET_NAME);
    object->set_object_version(version);
    // 本地头写成功后才登记策略并更新目录。
    if (ret == 0) {
      ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << "(): version stored in update method is: " << version << dendl;
      // 头以零偏移和零长度计入策略，沿用所选路径的脏状态。
      driver->get_policy_driver()->get_cache_policy()->update(dpp, key, 0, bl.length(), version, dirty, rgw::d4n::RefCount::NOOP, y);
      // 更新最新头，普通写缓存还会排入版本集合和桶名字集合。
      ret = object->set_head_obj_dir_entry(dpp, nullptr, y, true, dirty);
      // 目录上报负错误时直接结束，不回滚先前完成的下层写或缓存块。
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterWriter::" << __func__ << "(): BlockDirectory set method failed for head object, ret=" << ret << dendl;
        return ret;
      }
      // 仅脏头需要后台完成后端写入。
      if (dirty) {
        auto creationTime = ceph::real_clock::to_double(object->get_mtime());
        ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << "(): key=" << key << dendl;
        ldpp_dout(dpp, 20) << "D4NFilterWriter::" << __func__ << "(): obj->get_key()=" << obj->get_key() << dendl;
        // LFUDA 在清理锁内复制键和回写参数，解锁后通知线程，后台另建下层写入器并从 SSD 取正文。
        driver->get_policy_driver()->get_cache_policy()->update_dirty_object(dpp, key, version, false, accounted_size, creationTime, std::get<rgw_user>(obj->get_bucket()->get_owner()), objEtag, obj->get_bucket()->get_name(), obj->get_bucket()->get_bucket_id(), obj->get_key(), rgw::d4n::RefCount::NOOP, y);
        // 旧任务尚未开始时标为失效，已在回写时等它出队，此处忽略返回值。
        if (!prev_oid_in_cache.empty()) {
          driver->get_policy_driver()->get_cache_policy()->invalidate_dirty_object(dpp, prev_oid_in_cache);
        }
      }
    } else { //if get_cache_driver()->put()
      ldpp_dout(dpp, 0) << "D4NFilterWriter::" << __func__ << "(): put failed for head_oid_in_cache, ret=" << ret << dendl;
      // 原样返回 SSD 错误值，不清理正文，也不撤销直写路径已经完成的下层操作。
      return ret;
    }
  } else {
    ldpp_dout(dpp, 0) << "D4NFilterWriter::" << __func__ << "(): eviction failed for head_oid_in_cache, ret=" << ret << dendl;
    // 空间申请失败也会使完成接口报错。
    return ret;
  }
  // 写缓存不等新版本回写，后台 complete 返回负值时会移除任务，不会在队列中自动重试。
  return 0;
}

// 分段上传先让下层合并，再尝试缓存完整对象的头。
int D4NFilterMultipartUpload::complete(const DoutPrefixProvider *dpp,
				    optional_yield y, CephContext* cct,
				    std::map<int, std::string>& part_etags,
				    std::list<rgw_obj_index_key>& remove_objs,
				    uint64_t& accounted_size, bool& compressed,
				    RGWCompressionInfo& cs_info, off_t& ofs,
				    std::string& tag, ACLOwner& owner,
				    uint64_t olh_epoch,
				    rgw::sal::Object* target_obj,
            prefix_map_t& processed_prefixes,
            const char *if_match,
            const char *if_nomatch)
{
  //call next->complete to complete writing the object to the backend store
  // 传入解包后的目标和已处理前缀，此调用未显式转发两个匹配条件。
  auto ret = next->complete(dpp, y, cct, part_etags, remove_objs, accounted_size,
			compressed, cs_info, ofs, tag, owner, olh_epoch,
			nextObject(target_obj), processed_prefixes);
  // 合并失败不再尝试填充缓存。
  if (ret < 0) {
    return ret;
  }

  //Cache only the head object for multipart objects
  // 后续要操作过滤对象，调用方须传入 D4N 包装的目标。
  D4NFilterObject* d4n_target_obj = dynamic_cast<D4NFilterObject*>(target_obj);
  /* we want to always load latest object state from store
     to avoid reading stale state in case of object overwrites. */
  // 绕过缓存重读合并后的状态，加载失败也会继续使用句柄中的属性。
  d4n_target_obj->set_load_obj_from_store(true);
  d4n_target_obj->load_obj_state(dpp, y);
  rgw::sal::Attrs attrs = d4n_target_obj->get_attrs();
  // 将完整对象状态编码到本地头属性副本。
  d4n_target_obj->set_attrs_from_obj_state(dpp, y, attrs);
  bufferlist bl_val;
  // 显式记录分段标志，后续读取准备可交由下层解析分段。
  bool is_multipart = true;
  bl_val.append(std::to_string(is_multipart));
  attrs[RGW_CACHE_ATTR_MULTIPART] = std::move(bl_val);

  std::string version;
  // 合并结果按实例或对象标签区分版本，空版本只记录日志。
  d4n_target_obj->calculate_version(dpp, y, version, attrs);
  if (version.empty()) {
    ldpp_dout(dpp, 10) << "D4NFilterObject::" << __func__ << "(): version could not be calculated." << dendl;
  }

  bufferlist bl;
  // 构造无块范围的头键，不在此缓存各分段正文。
  std::string head_oid_in_cache = get_cache_block_prefix(d4n_target_obj, version);
  // we are evicting data if needed, since the head object will be a part of read cache, as the whole multipart object is written to the backend store
  // 后端已经合并成功，本地申请空间仍可能导致本接口报错。
  ret = driver->get_policy_driver()->get_cache_policy()->eviction(dpp, attrs.size(), y);
  if (ret == 0) {
    // 以零长度内容保存完整对象的属性。
    ret = driver->get_cache_driver()->put(dpp, head_oid_in_cache, bl, 0, attrs, y);
    if (ret == 0) {
      ldpp_dout(dpp, 20) << "D4NFilterMultipartUpload::" << __func__ << " version stored in update method is: " << d4n_target_obj->get_object_version() << dendl;
      // 下层已经合并分段，缓存头按干净条目登记，无需排队回写。
      driver->get_policy_driver()->get_cache_policy()->update(dpp, head_oid_in_cache, 0, bl.length(), version, false, rgw::d4n::RefCount::NOOP, y);
      // 目录更新失败只记录日志，与本地头写失败的处理不同。
      ret = d4n_target_obj->set_head_obj_dir_entry(dpp, nullptr, y, true);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "D4NFilterMultipartUpload::" << __func__ << "(): BlockDirectory set method failed for head object, ret=" << ret << dendl;
      }
    } else {
      ldpp_dout(dpp, 0) << "D4NFilterMultipartUpload::" << __func__ << "(): put for head object failed, ret=" << ret << dendl;
      // 返回本地分区错误不会撤销已完成的分段合并。
      return ret;
    }
  } else {
    ldpp_dout(dpp, 0) << "D4NFilterMultipartUpload::" << __func__ << "(): failed to cache head object during eviction, ret=" << ret << dendl;
    // 空间申请错误同样发生在后端成功之后。
    return ret;
  }

  return 0;
}

} } // namespace rgw::sal

extern "C" {

// 驱动工厂选中 D4N 时在既有存储驱动之外创建过滤层。
rgw::sal::Driver* newD4NFilter(rgw::sal::Driver* next, void* io_context, bool admin)
{
  // 借用调用者传入的事件循环，返回的新驱动由工厂继续初始化。
  rgw::sal::D4NFilterDriver* driver = new rgw::sal::D4NFilterDriver(next, *static_cast<boost::asio::io_context*>(io_context), admin);

  return driver;
}

}
