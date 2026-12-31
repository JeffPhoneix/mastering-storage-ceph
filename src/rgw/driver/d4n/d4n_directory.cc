#include <algorithm>
#include <boost/asio/consign.hpp>
#include <boost/algorithm/string.hpp>
#include <memory>
#include "common/dout.h"

#include "rgw/yield_completion.h"

#include "d4n_directory.h"

namespace rgw { namespace d4n {

// initiate a call to async_exec() on the connection's executor
// 将 Redis 操作切到连接的执行器，调用方可从其他执行器发起。
struct initiate_exec {
  // 发起对象持有连接，避免派发前连接失效。
  std::shared_ptr<boost::redis::connection> conn;

  // 向 Asio 暴露连接关联的执行器类型。
  using executor_type = boost::redis::connection::executor_type;
  // 按连接选择执行器，使池内各条连接可独立推进。
  executor_type get_executor() const noexcept { return conn->get_executor(); }

  // 完成处理器转交给 Redis，请求和响应仍由调用方保管。
  template <typename Handler, typename Response>
  void operator()(Handler handler, const boost::redis::request& req, Response& resp)
  {
    // 把连接寿命延长到最终完成处理器释放时。
    auto h = boost::asio::consign(std::move(handler), conn);
    // 在目标执行器内可直接发起，否则排队并保留两个引用。
    return boost::asio::dispatch(get_executor(),
        [c = conn, &req, &resp, h = std::move(h)] () mutable {
            // 由 Redis 在操作结束时交付错误码与字节数。
            return c->async_exec(req, resp, std::move(h));
    });
  }
};

// 让同一发起逻辑适配协程挂起和线程阻塞两种等待方式。
template <typename Response, typename CompletionToken>
auto async_exec(std::shared_ptr<connection> conn,
                const boost::redis::request& req,
                Response& resp, CompletionToken&& token)
{
  // 完成令牌决定如何等待，返回的字节数不代表命令修改数。
  return boost::asio::async_initiate<CompletionToken,
         void(boost::system::error_code, std::size_t)>(
      initiate_exec{std::move(conn)}, token, req, resp);
}


// 用一条池连接执行具有固定返回类型的请求。
template <typename... Types>
void redis_exec_cp(const DoutPrefixProvider* dpp,
                std::shared_ptr<rgw::d4n::RedisPool> pool,
                boost::system::error_code& ec,
                const boost::redis::request& req,
                boost::redis::response<Types...>& resp,
		optional_yield y)
{
//purpose: Execute a Redis command using a connection from the pool
	// 取到连接后池锁已释放，其他请求仍可借用剩余连接。
	std::shared_ptr<connection> conn = pool->acquire(dpp);
	try {

                // 等待响应填充，异步错误写入调用方的 ec。
    		async_exec(conn, req, resp, rgw::maybe_yield(dpp, y, ec));
	// 标准异常路径也要返还配额，再向目录层传播异常。
	} catch (const std::exception& e) {
		//release the connection upon exception
    		pool->release(conn);
    		throw;
	}
	//release the connection back to the pool after execution
	// 即使 ec 非零也归还，由上层解释错误。
	pool->release(conn);
}


// 变长管线用通用响应接收不同数量和类型的回复。
void redis_exec_cp(const DoutPrefixProvider* dpp,
                std::shared_ptr<rgw::d4n::RedisPool> pool,
                boost::system::error_code& ec,
                const boost::redis::request& req,
                boost::redis::generic_response& resp, optional_yield y)
{
	//purpose: Execute a Redis command using a connection from the pool
	// 整批请求只占一个借用名额。
	std::shared_ptr<connection> conn = pool->acquire(dpp);

	try {
                // 在等待结束前保持通用响应和请求引用有效。
    		async_exec(conn, req, resp, rgw::maybe_yield(dpp, y, ec));
	} catch (const std::exception& e) {
                        // 抛出时先归还连接，避免后续借用者永久少一个名额。
    			pool->release(conn);
    			throw;
	}
	//release the connection back to the pool after execution
	// 返回连接后调用者仍可解析自己的响应。
	pool->release(conn);
}

// 只接受四种布尔拼写，非法输入用负值与假区分。
int check_bool(std::string str) {
  // 真值统一转成便于写入哈希的数字。
  if (str == "true" || str == "1") {
    return 1;
  // 假值零也表示解析成功。
  } else if (str == "false" || str == "0") {
    return 0;
  } else {
    // 调用方必须先排除负值再转成布尔量。
    return -EINVAL;
  }
}

// 为变长回复选择共享连接或临时借用的池连接。
void redis_exec_connection_pool(const DoutPrefixProvider* dpp,
				std::shared_ptr<RedisPool> redis_pool,
				std::shared_ptr<connection> conn,
				boost::system::error_code& ec,
				const boost::redis::request& req,
				boost::redis::generic_response& resp,
				optional_yield y)
{
    // 缺少池是连接选择条件，不会在池执行失败后重发。
    if(!redis_pool)[[unlikely]]
    {
        // 直接在已有连接上等待本批回复。
        async_exec(conn, req, resp, rgw::maybe_yield(dpp, y, ec));
	ldpp_dout(dpp, 0) << "Directory::" << __func__ << " not using connection-pool, it's using the shared connection " << dendl;
    }
    else[[likely]]
        // 借还责任交给通用响应重载。
    	redis_exec_cp(dpp, redis_pool, ec, req, resp, y);
}

// 保留每条回复的静态类型，同时按是否注入池选择执行路径。
template <typename... Types>
void redis_exec_connection_pool(const DoutPrefixProvider* dpp,
				std::shared_ptr<RedisPool> redis_pool,
				std::shared_ptr<connection> conn,
				boost::system::error_code& ec,
				const boost::redis::request& req,
				boost::redis::response<Types...>& resp,
				optional_yield y)
{
    // 未设池的目录仍可复用构造时传入的连接。
    if(!redis_pool)[[unlikely]]
    {
        // 将完成错误重定向到 ec，供具体命令转换成负错误码。
        async_exec(conn, req, resp, rgw::maybe_yield(dpp, y, ec));
	ldpp_dout(dpp, 0) << "Directory::" << __func__ << " not using connection-pool, it's using the shared connection " << dendl;
    }
    else[[likely]]
        // 固定类型响应由模板重载在归还连接前填好。
    	redis_exec_cp(dpp, redis_pool, ec, req, resp, y);
}

// 探测缓存列举集合是否存在，不能据此判断后端桶是否存在。
int BucketDirectory::exist_key(const DoutPrefixProvider* dpp, const std::string& bucket_id, optional_yield y) {
  response<int> resp;

  try {
    boost::system::error_code ec;
    request req;
    // 桶目录直接使用桶实例 ID，无需附加对象名。
    req.push("EXISTS", bucket_id);

    // 等到 EXISTS 的整数回复可读再交给调用者。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 执行错误与正常的零计数分开返回。
    if (ec) {
      ldpp_dout(dpp, 0) << "BucketDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  // 请求构造或执行抛出的标准异常统一映射为参数错误。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BucketDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  // 此处在异常捕获范围外取值，正常结果为零或一。
  return std::get<0>(resp).value();
}

// 把对象名加入桶内同分集合，使后续按名字分页可行。
int BucketDirectory::zadd(const DoutPrefixProvider* dpp, const std::string& bucket_id, double score, const std::string& member, optional_yield y, Pipeline* pipeline)
{
  try {
    boost::system::error_code ec;
    // 只有已启动的管线才接管本次写入。
    if (pipeline && pipeline->is_pipeline()) {
      request& req = pipeline->get_request();
      // 固定零分忽略传入分值，CH 要求返回变化成员数。
      req.push("ZADD", bucket_id, "CH", std::to_string(0), member);
    } else {
      request req;
      // 无管线时构造独立命令，仍遵守同分约定。
      req.push("ZADD", bucket_id, "CH", std::to_string(0), member);

    response<std::string> resp;

    // 立即执行才能在本次调用中核对变化数。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

      // 通信失败直接返回底层负错误码。
      if (ec) {
        ldpp_dout(dpp, 0) << "BucketDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
        return -ec.value();
      }

      // 同名同分重复写也会得到零，这里会返回缺失。
      if (std::get<0>(resp).value() != "1") {
        ldpp_dout(dpp, 10) << "BucketDirectory::" << __func__ << "() Response value is: " << std::get<0>(resp).value() << dendl;
        return -ENOENT;
      }
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BucketDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  // 管线分支返回零只说明命令已经追加。
  return 0;

}

// 从缓存列举集合撤下单个名字，版本集合由其他路径维护。
int BucketDirectory::zrem(const DoutPrefixProvider* dpp, const std::string& bucket_id, const std::string& member, optional_yield y)
{
  try {
    boost::system::error_code ec;
    request req;
    // 只移除指定成员，不解除整个桶键。
    req.push("ZREM", bucket_id, member);
    response<std::string> resp;

    // 等待删除计数，以区分未命中和成功移除。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 无法完成请求时保留具体错误码。
    if (ec) {
      ldpp_dout(dpp, 0) << "BucketDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 没有成员被移除时报告缺失。
    if (std::get<0>(resp).value() != "1") {
      ldpp_dout(dpp, 10) << "BucketDirectory::" << __func__ << "() Response is: " << std::get<0>(resp).value() << dendl;
      return -ENOENT;
    }

  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BucketDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 在同分的桶集合中按 Redis 字典序边界截取一页。
int BucketDirectory::zrange(const DoutPrefixProvider* dpp, const std::string& bucket_id, const std::string& start, const std::string& stop, uint64_t offset, uint64_t count, std::vector<std::string>& members, optional_yield y)
{
  try {
    boost::system::error_code ec;
    request req;
    // 两个参数同时为零表示省略 LIMIT，取整个匹配区间。
    if (offset == 0 && count == 0) {
      req.push("ZRANGE", bucket_id, start, stop, "bylex");
    } else {
      // 偏移按成员计数，列举方可多取一项判断是否截断。
      req.push("ZRANGE", bucket_id, start, stop, "bylex", "LIMIT", offset, count);
    }

    response<std::vector<std::string> > resp;
    // 一次读取当前页全部名字，不在此查询对象头。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 读取失败时保留调用者原有输出。
    if (ec) {
      ldpp_dout(dpp, 0) << "BucketDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 空页用缺失表示，不覆盖已有成员向量。
    if (std::get<0>(resp).value().empty()) {
      ldpp_dout(dpp, 10) << "BucketDirectory::" << __func__ << "() Empty response" << dendl;
      return -ENOENT;
    }

    // 非空结果整体替换输出，保留 Redis 返回顺序。
    members = std::get<0>(resp).value();

  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BucketDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 从指定游标扫描一批匹配的对象名。
int BucketDirectory::zscan(const DoutPrefixProvider* dpp, const std::string& bucket_id, uint64_t cursor, const std::string& pattern, uint64_t count, std::vector<std::string>& members, uint64_t next_cursor, optional_yield y)
{
  try {
    boost::system::error_code ec;
    request req;

    // COUNT 是扫描量提示，匹配条数可能更少。
    req.push("ZSCAN", bucket_id, cursor, "MATCH", pattern, "COUNT", count);

    boost::redis::generic_response resp;
    // 通用响应保留聚合节点和交错的成员、分值。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 执行出错时没有可供推进的游标。
    if (ec) {
      ldpp_dout(dpp, 0) << "BucketDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 仅当通用结果可取值时才拆解节点。
    if (resp.has_value()) {
      const auto root_array = resp.value();
      ldpp_dout(dpp, 20) << "BucketDirectory::" << __func__ << "() aggregate size is: " << root_array.size() << dendl;
      auto size = root_array.size();
      // 至少需要聚合头和游标节点，短回复跳过解析。
      if (size >= 2) {
        //Nothing of interest at index 0, index 1 has the next cursor value
        // 下一游标仅写入局部副本，调用者拿不到新值。
        next_cursor = std::stoull(root_array[1].value);

        //skip the first 3 values to get the actual member, score
        // 跳过两层聚合头和游标，每隔一项追加一个名字。
        for (uint64_t i = 3; i < size; i = i+2) {
          members.emplace_back(root_array[i].value);
          ldpp_dout(dpp, 20) << "BucketDirectory::" << __func__ << "() member is: " << root_array[i].value << dendl;
        }
      }
    } else {
      // 无可用响应时用缺失结束扫描。
      return -ENOENT;
    }
  // 游标转换失败也走参数错误路径。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BucketDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 查对象名在桶内同分集合中的升序位置。
int BucketDirectory::zrank(const DoutPrefixProvider* dpp, const std::string& bucket_id, const std::string& member, uint64_t& rank, optional_yield y)
{
  try {
    boost::system::error_code ec;
    request req;

    // 排名以零为起点，不带分值返回。
    req.push("ZRANK", bucket_id, member);

    response<int> resp;
    // 请求整数结果，未为缺失成员另设可空槽。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 先检查执行状态，避免错误时写回名次。
    if (ec) {
      ldpp_dout(dpp, 0) << "BucketDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 只有取值成功才修改调用方的排名。
    rank = std::get<0>(resp).value();

  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BucketDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 一次移除缓存中的桶名录，其他对象键仍须单独清理。
int BucketDirectory::del(const DoutPrefixProvider* dpp, const std::string& bucket_id, optional_yield y)
{
  try {
    boost::system::error_code ec;
    request req;

    // UNLINK 先从键空间摘除，内存回收可在之后完成。
    req.push("UNLINK", bucket_id);

    response<int> resp;
    // 此处等待摘键结果，不等待后台释放内存。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 执行失败不能解释成桶集合原本为空。
    if (ec) {
      ldpp_dout(dpp, 0) << "BucketDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 只有确实摘掉一个桶键才算成功。
    if (std::get<0>(resp).value() != 1) {
      ldpp_dout(dpp, 10) << "BucketDirectory::" << __func__ << "() Response is: " << std::get<0>(resp).value() << dendl;
      return -ENOENT;
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BucketDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 对象哈希和版本集合共用此拼法，键本身不编码类型。
std::string ObjectDirectory::build_index(CacheObj* object) 
{
  return object->bucketName + "_" + object->objName;
}

// 检查由桶和对象名定位的键是否存在。
int ObjectDirectory::exist_key(const DoutPrefixProvider* dpp, CacheObj* object, optional_yield y) 
{
  std::string key = build_index(object);
  response<int> resp;

  try {
    boost::system::error_code ec;
    request req;
    // EXISTS 不验证键内是否包含所需版本。
    req.push("EXISTS", key);

    // 用当前目录的连接配置读取单键计数。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 返回负错误码，调用方不能把所有非零值都当成命中。
    if (ec) {
      ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  // 未找到键时正常返回零。
  return std::get<0>(resp).value();
}

// 把对象快照编码成哈希字段，未提供的其他字段不会由 HSET 删除。
int ObjectDirectory::set(const DoutPrefixProvider* dpp, CacheObj* object, optional_yield y)
{
  /* For existing keys, call get method beforehand. 
     Sets completely overwrite existing values. */
  // 先用输入名字定位键，再把名字本身随属性存入哈希。
  std::string key = build_index(object);

  std::string endpoint;
  std::list<std::string> redisValues;
    
  /* Creating a redisValues of the entry's properties */
  // 字段名和值交替排列，供一条 HSET 展开。
  redisValues.push_back("objName");
  redisValues.push_back(object->objName);
  redisValues.push_back("bucketName");
  redisValues.push_back(object->bucketName);
  redisValues.push_back("creationTime");
  redisValues.push_back(object->creationTime); 
  redisValues.push_back("dirty");
  int ret = -1;
  // 布尔成员先转数字串校验，正常只会产生零或一。
  if ((ret = check_bool(std::to_string(object->dirty))) != -EINVAL) {
    object->dirty = (ret != 0);
  } else {
    ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: Invalid bool value" << dendl;
    // 校验失败时尚未向 Redis 提交任何字段。
    return -EINVAL;
  }
  redisValues.push_back(std::to_string(object->dirty));
  redisValues.push_back("hosts");

  // 将各缓存端点串接，集合遍历顺序不表示副本优先级。
  for (auto const& host : object->hostsList) {
    if (endpoint.empty())
      endpoint = host + "_";
    else
      endpoint = endpoint + host + "_";
  }

  // 非空时去掉最后的分隔符，空集合写空串。
  if (!endpoint.empty())
    endpoint.pop_back();

  redisValues.push_back(endpoint);
  // 标签、总长度和所有者信息供列举使用。
  redisValues.push_back("etag");
  redisValues.push_back(object->etag);
  redisValues.push_back("objSize");
  redisValues.push_back(std::to_string(object->size));
  redisValues.push_back("userId");
  redisValues.push_back(object->user_id);
  redisValues.push_back("displayName");
  redisValues.push_back(object->display_name);

  try {
    boost::system::error_code ec;
    response<ignore_t> resp;
    request req;
    // 一条命令覆盖所列字段，没有仅键不存在才写的限制。
    req.push_range("HSET", key, redisValues);

    // 忽略新增字段数，覆盖已有值也可成功。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 返回执行错误，不在这里重试覆盖。
    if (ec) {
      ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 读对象哈希并就地填充调用者的结构。
int ObjectDirectory::get(const DoutPrefixProvider* dpp, CacheObj* object, optional_yield y) 
{
  std::string key = build_index(object);
  std::vector<std::string> fields;
  ldpp_dout(dpp, 10) << "ObjectDirectory::" << __func__ << "(): index is: " << key << dendl;

  // 查询次序必须与 ObjectFields 的下标一致。
  fields.push_back("objName");
  fields.push_back("bucketName");
  fields.push_back("creationTime");
  fields.push_back("dirty");
  fields.push_back("hosts");
  fields.push_back("etag");
  fields.push_back("objSize");
  fields.push_back("userId");
  fields.push_back("displayName");

  try {
    boost::system::error_code ec;
    response< std::vector<std::string> > resp;
    request req;
    // HMGET 按字段清单顺序返回值，不依赖哈希内部排列。
    req.push_range("HMGET", key, fields);

    // 等待整组字段返回后再修改对象。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 传输失败时不尝试解释字段。
    if (ec) {
      ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 这里只判断整个向量是否为空，没有逐列验证缺失值。
    if (std::get<0>(resp).value().empty()) {
      ldpp_dout(dpp, 10) << "ObjectDirectory::" << __func__ << "(): No values returned." << dendl;
      return -ENOENT;
    }

    using Fields = rgw::d4n::ObjectFields;
    // 先回填身份和时间，后续转换失败不会撤销这些赋值。
    object->objName = std::get<0>(resp).value()[std::size_t(Fields::ObjName)];
    object->bucketName = std::get<0>(resp).value()[std::size_t(Fields::BucketName)];
    object->creationTime = std::get<0>(resp).value()[std::size_t(Fields::CreationTime)];
    // 脏位按整数解析，节点串按写入时的下划线拆开。
    object->dirty = (std::stoi(std::get<0>(resp).value()[std::size_t(Fields::Dirty)]) != 0);
    boost::split(object->hostsList, std::get<0>(resp).value()[std::size_t(Fields::Hosts)], boost::is_any_of("_"));
    object->etag = std::get<0>(resp).value()[std::size_t(Fields::Etag)];
    // 将十进制总字节数还原为无符号数。
    object->size = std::stoull(std::get<0>(resp).value()[std::size_t(Fields::ObjSize)]);
    object->user_id = std::get<0>(resp).value()[std::size_t(Fields::UserID)];
    object->display_name = std::get<0>(resp).value()[std::size_t(Fields::DisplayName)];
  // 取值或数字转换异常返回参数错误，输出可能只填了一部分。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

/* Note: This method is not compatible for use on Ubuntu systems. */
// 在 Redis 事务内复制对象键并修正副本的桶和名字。
int ObjectDirectory::copy(const DoutPrefixProvider* dpp, CacheObj* object, const std::string& copyName, const std::string& copyBucketName, optional_yield y)
{
  std::string key = build_index(object);
  // 目标键由新桶与新名字组成，源元数据留在 Redis 侧复制。
  auto copyObj = CacheObj{ .objName = copyName, .bucketName = copyBucketName };
  std::string copyKey = build_index(&copyObj);

  try {
    boost::system::error_code ec;
    // 前三个槽接收事务开始和排队回复，实际结果在 EXEC 内。
    response<
      ignore_t,
      ignore_t,
      ignore_t,
      response<std::optional<int>, std::optional<int>> 
    > resp;
    request req;
    // 将复制和改名连续执行，事务内没有按复制结果跳过改名。
    req.push("MULTI");
    // 未指定 REPLACE，目标已存在时复制可返回零。
    req.push("COPY", key, copyKey);
    // 即使复制未发生，这条写入仍可能修改或创建目标哈希。
    req.push("HSET", copyKey, "objName", copyName, "bucketName", copyBucketName);
    req.push("EXEC");

    // 等待整个事务的嵌套回复。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 执行错误直接传回，不发补偿命令。
    if (ec) {
      ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 只看 EXEC 中 COPY 的结果，未核对第二项 HSET。
    if (std::get<0>(std::get<3>(resp).value()).value().value() == 1) {
      return 0;
    } else {
      ldpp_dout(dpp, 10) << "ObjectDirectory::" << __func__ << "(): No values copied." << dendl;
      return -ENOENT;
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }
}

// 删除桶内多条对象记录时合并网络请求。
int ObjectDirectory::del(const DoutPrefixProvider* dpp, std::vector<CacheObj>& objects, optional_yield y) 
{
  request req;
  // 每个输入对象生成独立的摘键命令。
  for (auto object : objects) {
    std::string key = build_index(&object);
    ldpp_dout(dpp, 10) << "ObjectDirectory::" << __func__ << "(): index is: " << key << dendl;

    req.push("UNLINK", key);
  }

  try {
    boost::system::error_code ec;
    boost::redis::generic_response resp;

    // 接收整批通用回复，不核对逐键删除数。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 批次错误不会撤销已摘除的键。
    if (ec) {
      ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0; 
}

// 删除单个对象目录键并检查删除计数。
int ObjectDirectory::del(const DoutPrefixProvider* dpp, CacheObj* object, optional_yield y) 
{
  std::string key = build_index(object);
  ldpp_dout(dpp, 10) << "ObjectDirectory::" << __func__ << "(): index is: " << key << dendl;

  try {
    boost::system::error_code ec;
    response<int> resp;
    request req;
    // 只摘对象键，关联块不在本次请求内。
    req.push("UNLINK", key);

    // 等待 UNLINK 回复供单键校验。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 先取计数再查 ec，零计数会先返回缺失。
    if (!std::get<0>(resp).value()) {
      ldpp_dout(dpp, 10) << "ObjectDirectory::" << __func__ << "(): No values deleted." << dendl;
      return -ENOENT;
    }

    // 只有前面取值通过后才返回执行错误。
    if (ec) {
      ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0; 
}

// 修改一列，节点列需先读取旧串，脏位列需统一编码。
int ObjectDirectory::update_field(const DoutPrefixProvider* dpp, CacheObj* object, const std::string& field, std::string& value, optional_yield y)
{
  int ret = -1;
  std::string key = build_index(object);

  // 条件按非零判断，负错误也会进入写路径，键缺失返回零时反而跳过。
  if ((ret = exist_key(dpp, object, y))) {
    try {
      // 节点追加分两次请求完成，并发修改可能被后写覆盖。
      if (field == "hosts") {
	/* Append rather than overwrite */
	ldpp_dout(dpp, 20) << "ObjectDirectory::" << __func__ << "(): Appending to hosts list." << dendl;

	boost::system::error_code ec;
	response<std::string> resp;
	request req;
	// 只取待追加的端点串。
	req.push("HGET", key, field);

    // 必须等旧值可读才能合并新节点。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

	// 读失败时不再执行后续 HSET。
	if (ec) {
	  ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
	  return -ec.value();
	}

	/* If entry exists, it should have at least one host */
	// 假设原串已有端点，不去重并把完整结果写回引用。
	std::get<0>(resp).value() += "_";
	std::get<0>(resp).value() += value;
	value = std::get<0>(resp).value();
      // 只有脏位需要把文本真假转为数字串。
      } else if (field == "dirty") { 
	int ret = -1;
	// 先区分非法值和合法的零再覆盖入参。
	if ((ret = check_bool(value)) != -EINVAL) {
          bool val = (ret != 0);
	  value = std::to_string(val);
	} else {
	  ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: Invalid bool value" << dendl;
	  return -EINVAL;
	}
      }

      boost::system::error_code ec;
      response<ignore_t> resp;
      request req;
      // 其他字段原样写，存在性检查与写入之间没有事务保护。
      req.push("HSET", key, field, value);

    // 单独执行字段覆盖，不检查是否新建了字段。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

      // 此时入参可能已经改变，写失败也不会恢复。
      if (ec) {
	ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
	return -ec.value();
      }

      return 0; 
    } catch (std::exception &e) {
      ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
      return -EINVAL;
    }
  // 前面的非零条件已接收负值，此分支无法匹配负的缺失码。
  } else if (ret == -ENOENT) {
    ldpp_dout(dpp, 10) << "ObjectDirectory::" << __func__ << "(): Object does not exist." << dendl;
  } else {
    ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "(): ERROR: ret=" << ret << dendl;
  }
  
  // EXISTS 返回零时未执行写入也返回零。
  return ret;
}

// 给对象的版本集合登记成员，写头路径用修改时间作分值。
int ObjectDirectory::zadd(const DoutPrefixProvider* dpp, CacheObj* object, double score, const std::string& member, optional_yield y, Pipeline* pipeline)
{
  std::string key = build_index(object);
  try {
    boost::system::error_code ec;
    // 外部管线开启时与头记录、桶名字一起排队。
    if (pipeline && pipeline->is_pipeline()) {
      request& req = pipeline->get_request();
      // 版本串是成员，同版本改分值也计入 CH。
      req.push("ZADD", key, "CH", std::to_string(score), member);
    } else {
      request req;
      // 独立请求使用相同的版本排序规则。
      req.push("ZADD", key, "CH", std::to_string(score), member);

      response<std::string> resp;
      // 立即发送时本函数负责读取变化数。
      redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

      // 执行错误优先于成员计数判断。
      if (ec) {
        ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
        return -ec.value();
      }

      // 已有成员且分值未变也会返回缺失。
      if (std::get<0>(resp).value() != "1") {
        ldpp_dout(dpp, 10) << "ObjectDirectory::" << __func__ << "() Response value is: " << std::get<0>(resp).value() << dendl;
        return -ENOENT;
      }
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;

}

// 按升序下标取对象版本，首尾排名都包含在范围内。
int ObjectDirectory::zrange(const DoutPrefixProvider* dpp, CacheObj* object, int start, int stop, std::vector<std::string>& members, optional_yield y)
{
  std::string key = build_index(object);
  try {
    boost::system::error_code ec;
    request req;
    // 未指定 BYSCORE，两个整数表示排名而非时间。
    req.push("ZRANGE", key, std::to_string(start), std::to_string(stop));

    response<std::vector<std::string> > resp;
    // 等待按分值排列的版本串列表。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 取版本失败时不改输出。
    if (ec) {
      ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 升序接口将空区间当作缺失。
    if (std::get<0>(resp).value().empty()) {
      ldpp_dout(dpp, 10) << "ObjectDirectory::" << __func__ << "() Empty response" << dendl;
      return -ENOENT;
    }

    // 只有命中才替换调用者原有版本列表。
    members = std::get<0>(resp).value();

  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 从高分端取版本，写头按时间计分时零号位置对应最新分值。
int ObjectDirectory::zrevrange(const DoutPrefixProvider* dpp, CacheObj* object, const std::string& start, const std::string& stop, std::vector<std::string>& members, optional_yield y)
{
  std::string key = build_index(object);
  try {
    boost::system::error_code ec;
    request req;
    // 起止字符串直接作为排名参数传递。
    req.push("ZREVRANGE", key, start, stop);

    response<std::vector<std::string> > resp;
    // 请求成员本身，不返回排序时间。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 只有执行成功才交付列表。
    if (ec) {
      ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 降序接口允许空列表覆盖原输出并返回成功。
    members = std::get<0>(resp).value();

  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 按版本串撤下一个成员，保留同名对象的其他版本。
int ObjectDirectory::zrem(const DoutPrefixProvider* dpp, CacheObj* object, const std::string& member, optional_yield y)
{
  std::string key = build_index(object);
  try {
    boost::system::error_code ec;
    request req;
    // 用成员精确匹配，无需知道写入时的分值。
    req.push("ZREM", key, member);
    response<std::string> resp;

    // 同步取得实际移除数。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 传输错误直接交给上层。
    if (ec) {
      ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 删除数为零说明未移除指定版本。
    if (std::get<0>(resp).value() != "1") {
      ldpp_dout(dpp, 10) << "ObjectDirectory::" << __func__ << "() Response is: " << std::get<0>(resp).value() << dendl;
      return -ENOENT;
    }

  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 按分值清理版本，时间相同的多个成员可一起命中。
int ObjectDirectory::zremrangebyscore(const DoutPrefixProvider* dpp, CacheObj* object, double min, double max, optional_yield y)
{
  std::string key = build_index(object);
  try {
    boost::system::error_code ec;
    request req;
    // 两端直接传数字，默认包含上下界。
    req.push("ZREMRANGEBYSCORE", key, std::to_string(min), std::to_string(max));
    response<std::string> resp;

    // 等待区间删除数，调用方无需逐个枚举版本。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 执行失败时没有额外的逐版本补偿。
    if (ec) {
      ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 只区分零和非零，删除多个也返回成功。
    if (std::get<0>(resp).value() == "0") {
      ldpp_dout(dpp, 10) << "ObjectDirectory::" << __func__ << "() No element removed!" << dendl;
      return -ENOENT;
    }

  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 为单个对象分配递增序号。
int ObjectDirectory::incr(const DoutPrefixProvider* dpp, CacheObj* object, optional_yield y)
{
  std::string key = build_index(object);
  // 追加后缀隔离整数计数器和对象版本集合。
  key = key + "_versioned_epoch";
  uint64_t value;
  try {
    boost::system::error_code ec;
    request req;
    // 由 Redis 原子递增，首次从零开始加一。
    req.push("INCR", key);
    response<std::string> resp;

    // 读取递增后的值，未在本地另做读改写。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 出错时不自动重发，避免重复递增。
    if (ec) {
      ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 无法转为无符号整数时由下方异常分支返回参数错误。
    value = std::stoull(std::get<0>(resp).value());

  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  // 返回类型为 int，未检查宽整数是否超出范围。
  return value;
}

// 查询指定版本从低分端起算的排名。
int ObjectDirectory::zrank(const DoutPrefixProvider* dpp, CacheObj* object, const std::string& member, std::string& index, optional_yield y)
{
  std::string key = build_index(object);
  try {
    boost::system::error_code ec;
    request req;
    // 按成员而非时间查找，可区分同分版本。
    req.push("ZRANK", key, member);
    response<std::string> resp;

    // 等待文本形式的排名回复。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 出错时保留原来的输出字符串。
    if (ec) {
      ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 直接交付字符串，不在这里区分空值和数字。
    index = std::get<0>(resp).value();

  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "ObjectDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }
  return 0;
}

// 目录块键同时包含起始偏移与长度，版本前缀由调用方提供。
std::string BlockDirectory::build_index(CacheBlock* block) 
{
  return block->cacheObj.bucketName + "_" + block->cacheObj.objName + "_" + std::to_string(block->blockID) + "_" + std::to_string(block->size);
}

// 根据完整块键探测元数据，不读取缓存正文。
int BlockDirectory::exist_key(const DoutPrefixProvider* dpp, CacheBlock* block, optional_yield y) 
{
  std::string key = build_index(block);
  response<int> resp;

  try {
    boost::system::error_code ec;
    request req;
    // 即使偏移相同，长度不同也会查另一个键。
    req.push("EXISTS", key);

    // 等待单键存在计数。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 负执行错误与未命中的零分别返回。
    if (ec) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  // 正常回复只表示目录键是否存在。
  return std::get<0>(resp).value();
}

// 将块和嵌入对象展开成一组供 HSET 使用的字段对。
template<SeqContainer Container>
int BlockDirectory::set_values(const DoutPrefixProvider* dpp, CacheBlock& block, Container& redisValues, optional_yield y)
{
  std::string hosts;
  /* Creating a redisValues of the entry's properties */
  // 前五项记录偏移、版本、删除语义、块长和策略权重。
  redisValues.push_back("blockID");
  redisValues.push_back(std::to_string(block.blockID));
  redisValues.push_back("version");
  redisValues.push_back(block.version);
  redisValues.push_back("deleteMarker");
  int ret = -1;
  // 删除标记按布尔规则校验后以数字串保存。
  if ((ret = check_bool(std::to_string(block.deleteMarker))) != -EINVAL) {
    block.deleteMarker = (ret != 0);
  } else {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: Invalid bool value for delete marker" << dendl;
    // 非法标记会中止编码，调用方不能提交半组字段。
    return -EINVAL;
  }
  redisValues.push_back(std::to_string(block.deleteMarker));
  // 此处写本块字节数，后面的 objSize 才是对象总长。
  redisValues.push_back("size");
  redisValues.push_back(std::to_string(block.size));
  redisValues.push_back("globalWeight");
  redisValues.push_back(std::to_string(block.globalWeight));
  // 复制目录定位信息，便于读回时恢复对象上下文。
  redisValues.push_back("objName");
  redisValues.push_back(block.cacheObj.objName);
  redisValues.push_back("bucketName");
  redisValues.push_back(block.cacheObj.bucketName);
  redisValues.push_back("creationTime");
  redisValues.push_back(block.cacheObj.creationTime);
  redisValues.push_back("dirty");
  // 脏位来自嵌入对象，与删除标记分别编码。
  if ((ret = check_bool(std::to_string(block.cacheObj.dirty))) != -EINVAL) {
    block.cacheObj.dirty = (ret != 0);
  } else {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: Invalid bool value" << dendl;
    return -EINVAL;
  }
  redisValues.push_back(std::to_string(block.cacheObj.dirty));
  redisValues.push_back("hosts");

  hosts.clear();
  // 每个端点后先补分隔符，节点顺序取决于集合遍历。
  for (auto const& host : block.cacheObj.hostsList) {
    if (hosts.empty())
    hosts = host + "_";
    else
    hosts = hosts + host + "_";
  }

  // 仅非空时去尾，避免空集合弹出字符。
  if (!hosts.empty())
  hosts.pop_back();

  redisValues.push_back(hosts);
  // 头记录携带列举所需的标签、计费长度和所有者。
  redisValues.push_back("etag");
  redisValues.push_back(block.cacheObj.etag);
  redisValues.push_back("objSize");
  redisValues.push_back(std::to_string(block.cacheObj.size));
  redisValues.push_back("userId");
  redisValues.push_back(block.cacheObj.user_id);
  redisValues.push_back("displayName");
  redisValues.push_back(block.cacheObj.display_name);

  return 0;
}

// 单块写可独立执行，也可加入写头阶段的跨目录管线。
int BlockDirectory::set(const DoutPrefixProvider* dpp, CacheBlock* block, optional_yield y, Pipeline* pipeline)
{
  /* For existing keys, call get method beforehand. 
     Sets completely overwrite existing values. */
  // 使用编码前的名字、偏移与长度确定写入位置。
  std::string key = build_index(block);
  ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "(): index is: " << key << dendl;

  std::vector<std::string> redisValues;

  // 先在本地生成完整字段对。
  auto ret = set_values(dpp, *block, redisValues, y);
  // 编码失败直接退出，外部管线尚未追加本条命令。
  if (ret < 0) {
    return ret;
  }

  try {
    boost::system::error_code ec;
    response<ignore_t> resp;
    // 已启动的管线接管执行时机。
    if (pipeline && pipeline->is_pipeline()) {
      request& req = pipeline->get_request();
      // 此处只登记写哈希命令，返回零时未必已经发出。
      req.push_range("HSET", key, redisValues);
    } else {
      request req;
      // 没有活动管线就单独构造块写请求。
      req.push_range("HSET", key, redisValues);

      // 直接等待写入回复，不按新增字段数量判断覆盖结果。
      redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);
      // 连接层错误按负值上送。
      if (ec) {
        ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
        return -ec.value();
      }
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 将多个数据块的目录写入合并到一个请求中。
int BlockDirectory::set(const DoutPrefixProvider* dpp, std::vector<CacheBlock>& blocks, optional_yield y)
{
  request req;
  // 逐块复制后编码，修改副本不会改变调用者的块数组。
  for (auto block : blocks) {
    std::string key = build_index(&block);
    ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "(): index is: " << key << dendl;

    //std::string hosts;
    std::list<std::string> redisValues;
    // 每轮用新链表，防止上个块的字段混入。
    auto ret = set_values(dpp, block, redisValues, y);
    // 任一块编码失败都会在整批发送前退出。
    if (ret < 0) {
      return ret;
    }
    // 各块独占一条 HSET，批量发送不提供事务回滚。
    req.push_range("HSET", key, redisValues);
  }

  try {
    boost::system::error_code ec;
    boost::redis::generic_response resp;
    // 所有命令共用一次执行，不逐项确认哈希变更。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);
    // 出错后不清除可能已写入的部分记录。
    if (ec) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 根据编译期下标序列构造重复的响应槽类型。
template<typename T, typename Seq>
struct expander;

// 每个序号对应一条 HMGET 的结果位置。
template<typename T, std::size_t... Is>
struct expander<T, std::index_sequence<Is...>> {
// 让不同下标都展开为同一种元素类型。
template<typename E, std::size_t>
using elem = E;

// 将所有槽打包到同一个强类型响应中。
using type = boost::redis::response<elem<T, Is>...>;
};

// 把指定槽数转换成从零开始的下标序列。
template <size_t N, class Type>
struct redis_response
{
  // 生成恰好 N 个相同类型的回复位置。
  using type = typename expander<Type, std::make_index_sequence<N>>::type;
};

// 用编译期常量依次访问异构元组中的位置。
template <typename Integer, Integer ...I, typename F>
constexpr void constexpr_for_each(std::integer_sequence<Integer, I...>, F &&func)
{
    // 逗号折叠保证按下标顺序调用解析函数。
    (func(std::integral_constant<Integer, I>{}) , ...);
}

// 为固定数量的回复生成逐项访问代码。
template <auto N, typename F>
constexpr void constexpr_for(F &&func)
{
    // 没有槽位时不实例化遍历调用。
    if constexpr (N > 0)
    {
        constexpr_for_each(std::make_integer_sequence<decltype(N), N>{}, std::forward<F>(func));
    }
}

// 把定长回复转成与请求位置对齐的二维数组。
template <typename T>
void parse_response(T t, std::vector<std::vector<std::string>>& responses)
{
    // 遍历全部槽位，空结果也占一个位置。
    constexpr_for<std::tuple_size_v<T>>([&](auto index)
    {
      std::vector<std::string> empty_vector;
      constexpr auto i = index.value;
      // 先检查可选值是否存在，再取字段向量。
      if (std::get<i>(t).value().has_value()) {
        // 空字段组用空向量占位，后续块不会前移。
        if (std::get<i>(t).value().value().empty()) {
          responses.emplace_back(empty_vector);
        } else {
          // 非空时保留 Redis 的字段顺序。
          responses.emplace_back(std::get<i>(t).value().value());
        }
      } else {
        // 缺值与空字段组采用相同的占位方式。
        responses.emplace_back(empty_vector);
      }
    });
}

//explicit instantiation for 100 elements
// 在本编译单元生成百槽批量读取实现。
template int BlockDirectory::get<100>(const DoutPrefixProvider* dpp, std::vector<CacheBlock>& blocks, optional_yield y);

// 批量取固定字段，调用者须保证块数不超过响应槽数。
template <size_t N>
int BlockDirectory::get(const DoutPrefixProvider* dpp, std::vector<CacheBlock>& blocks, optional_yield y)
{
  request req;
  // 每个槽允许缺值，以便按原下标匹配输入。
  typename redis_response<N, std::optional<std::vector<std::string>>>::type resp;
  // 按输入顺序为每个块准备独立查询。
  for (auto block : blocks) {
    std::string key = build_index(&block);
    std::vector<std::string> fields;
    ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "(): index is: " << key << dendl;

    // 字段次序与 BlockFields 对齐，位置决定后续解码含义。
    fields.push_back("blockID");
    fields.push_back("version");
    fields.push_back("deleteMarker");
    fields.push_back("size");
    fields.push_back("globalWeight");

    fields.push_back("objName");
    fields.push_back("bucketName");
    fields.push_back("creationTime");
    fields.push_back("dirty");
    fields.push_back("hosts");
    fields.push_back("etag");
    fields.push_back("objSize");
    fields.push_back("userId");
    fields.push_back("displayName");

    try {
      // 每个键追加一条 HMGET，尚未发往连接。
      req.push_range("HMGET", key, fields);
    // 组装异常终止整批，不发送已组装的前缀。
    } catch (std::exception &e) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
      return -EINVAL;
    }
  } //end - for

  try {
    boost::system::error_code ec;
    // 一次提交并等待定长响应就绪。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 执行错误阻止后续就地回填。
    if (ec) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  std::vector<std::vector<std::string>> responses;
  // 槽位解析在上方捕获范围外，取值异常不会在此转成错误码。
  parse_response<decltype(resp)>(resp, responses);

  // 只遍历实际传入的块，未使用的尾部槽不参与回填。
  for (size_t i = 0; i < blocks.size(); i++) {
    CacheBlock* block = &blocks[i];
    auto vec = responses[i];
    // 遇到空槽保持输入块原样，继续解码后面的块。
    if (vec.empty()) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "(): No values returned for key=" << build_index(block) << dendl;
      continue;
    }

    using Fields = rgw::d4n::BlockFields;
    // 非空槽按完整字段组读取，数字转换失败可向外抛出。
    block->blockID = std::stoull(vec[std::size_t(Fields::BlockID)]);
    block->version = vec[std::size_t(Fields::Version)];
    block->deleteMarker = (std::stoi(vec[std::size_t(Fields::DeleteMarker)]) != 0);
    block->size = std::stoull(vec[std::size_t(Fields::Size)]);
    block->globalWeight = std::stoull(vec[std::size_t(Fields::GlobalWeight)]);
    // 后半段还原对象身份、脏位与可访问端点。
    block->cacheObj.objName = vec[std::size_t(Fields::ObjName)];
    block->cacheObj.bucketName = vec[std::size_t(Fields::BucketName)];
    block->cacheObj.creationTime = vec[std::size_t(Fields::CreationTime)];
    block->cacheObj.dirty = (std::stoi(vec[std::size_t(Fields::Dirty)]) != 0);
    // 把目录串拆回节点集合，随后恢复列举信息。
    boost::split(block->cacheObj.hostsList, vec[std::size_t(Fields::Hosts)], boost::is_any_of("_"));
    block->cacheObj.etag = vec[std::size_t(Fields::Etag)];
    block->cacheObj.size = std::stoull(vec[std::size_t(Fields::ObjSize)]);
    block->cacheObj.user_id = vec[std::size_t(Fields::UserID)];
    block->cacheObj.display_name = vec[std::size_t(Fields::DisplayName)];
  }

  return 0;
}

// 查单个块并用回复覆盖输入结构中的元数据。
int BlockDirectory::get(const DoutPrefixProvider* dpp, CacheBlock* block, optional_yield y) 
{
  std::string key = build_index(block);
  std::vector<std::string> fields;
  ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "(): index is: " << key << dendl;

  // 前五个位置与块编码顺序一致，后面九个描述对象。
  fields.push_back("blockID");
  fields.push_back("version");
  fields.push_back("deleteMarker");
  fields.push_back("size");
  fields.push_back("globalWeight");

  fields.push_back("objName");
  fields.push_back("bucketName");
  fields.push_back("creationTime");
  fields.push_back("dirty");
  fields.push_back("hosts");
  fields.push_back("etag");
  fields.push_back("objSize");
  fields.push_back("userId");
  fields.push_back("displayName");

  try {
    boost::system::error_code ec;
    response< std::optional<std::vector<std::string>> > resp;
    request req;
    // 固定字段顺序让下方可按数字下标解码。
    req.push_range("HMGET", key, fields);

    // 等待可选的字段向量返回。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 执行失败时不触碰输出结构。
    if (ec) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 已取到的空向量返回缺失，可选值本身为空则取值会抛出。
    if (std::get<0>(resp).value().value().empty()) {
      ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "(): No values returned for key=" << key << dendl;
      return -ENOENT;
    } 

    // 前五列恢复块定位和策略状态。
    block->blockID = std::stoull(std::get<0>(resp).value().value()[0]);
    block->version = std::get<0>(resp).value().value()[1];
    block->deleteMarker = (std::stoi(std::get<0>(resp).value().value()[2]) != 0);
    block->size = std::stoull(std::get<0>(resp).value().value()[3]);
    block->globalWeight = std::stoull(std::get<0>(resp).value().value()[4]);
    // 从第六列起恢复对象身份和块持有者。
    block->cacheObj.objName = std::get<0>(resp).value().value()[5];
    block->cacheObj.bucketName = std::get<0>(resp).value().value()[6];
    block->cacheObj.creationTime = std::get<0>(resp).value().value()[7];
    block->cacheObj.dirty = (std::stoi(std::get<0>(resp).value().value()[8]) != 0);
    // 根据下划线还原端点，剩余列用于列表结果。
    boost::split(block->cacheObj.hostsList, std::get<0>(resp).value().value()[9], boost::is_any_of("_"));
    block->cacheObj.etag = std::get<0>(resp).value().value()[10];
    block->cacheObj.size = std::stoull(std::get<0>(resp).value().value()[11]);
    block->cacheObj.user_id = std::get<0>(resp).value().value()[12];
    block->cacheObj.display_name = std::get<0>(resp).value().value()[13];
  // 缺值或数字解析异常返回参数错误，已写入的字段不回滚。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 用通用响应读取数量可变的块哈希，按字段名解释各值。
int BlockDirectory::get(const DoutPrefixProvider* dpp, std::vector<CacheBlock>& blocks, optional_yield y)
{
  boost::redis::generic_response resp;
  request req;
  // 每个输入块对应一个聚合回复，顺序用于定位回填目标。
  for (auto block : blocks) {
    std::string key = build_index(&block);
    std::vector<std::string> fields;
    ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "(): index is: " << key << dendl;

    // 这里虽列出字段，实际 HGETALL 不使用此清单过滤。
    fields.push_back("blockID");
    fields.push_back("version");
    fields.push_back("deleteMarker");
    fields.push_back("size");
    fields.push_back("globalWeight");

    fields.push_back("objName");
    fields.push_back("bucketName");
    fields.push_back("creationTime");
    fields.push_back("dirty");
    fields.push_back("hosts");
    fields.push_back("etag");
    fields.push_back("objSize");
    fields.push_back("userId");
    fields.push_back("displayName");

    try {
      // 请求完整哈希，返回顺序由字段名解析逻辑处理。
      req.push("HGETALL", key);
    // 构建命令失败时整批尚未执行。
    } catch (std::exception &e) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
      return -EINVAL;
    }
  } //end - for

  try {
    boost::system::error_code ec;
    // 此重载绕过连接池，直接在共享连接上等待通用响应。
    async_exec(conn, req, resp, rgw::maybe_yield(dpp, y, ec));

    // 执行错误发生在解析前，不会回填部分块。
    if (ec) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }
  //i is used to index blocks
  //j is used to keep a track of number of elements for aggregate type map or array
  // i 指向当前块，j 记录该块已识别并赋值的字段对数。
  auto i = 0, j = 0;
  // 从等待字段名开始，识别后才把下一节点当值。
  bool field_key=true, field_val=false;
  std::string key, fieldkey, fieldval, prev_val;
  int num_elements = 0;
  // 逐个消费扁平化的聚合头和数据节点，转换异常在前面的捕获范围外。
  for (auto& element : resp.value()) {
    ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "(): i is: " << i << dendl;
    CacheBlock* block = &blocks[i];
    std::string key = build_index(block);
    ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "(): index is: " << key << dendl;
    // 聚合头给出本轮要匹配的数量，头本身不写入字段。
    if (element.data_type == boost::redis::resp3::type::array || element.data_type == boost::redis::resp3::type::map) {
      num_elements = element.aggregate_size;
      // 空哈希也占一个块位置，直接前进并重置计数。
      if (num_elements == 0) {
        i++;
        j = 0;
      }
      ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "() num_elements: " << num_elements << dendl;
      continue;
    } else {
      // 只在当前聚合尚未计满时消费字段。
      if (j < num_elements) {
        // 需要字段名时只接受下列已知拼写。
        if (field_key && !field_val) {
          if (element.value == "blockID" || element.value == "version" || element.value == "deleteMarker" ||
              element.value == "size" || element.value == "globalWeight" || element.value == "objName" ||
              element.value == "bucketName" || element.value == "creationTime" || element.value == "dirty" ||
              element.value == "hosts" || element.value == "etag" || element.value == "objSize" ||
              element.value == "userId" || element.value == "displayName") {
            // 记住名称供下一节点分派，未知名字不会增加已完成计数。
            prev_val = element.value;
            ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "() field key: " << prev_val << dendl;
            field_key = false;
            field_val = true;
          }
          continue;
        } else {
          ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "() field val: " << element.value << dendl;
          // 按前一节点识别的名字解释当前值，偏移按无符号字节数读取。
          if (prev_val == "blockID") {
            block->blockID = std::stoull(element.value);
          // 版本原样保留，删除标记则按数字真假还原。
          } else if (prev_val == "version") {
            block->version = element.value;
          } else if (prev_val == "deleteMarker") {
            block->deleteMarker = (std::stoi(element.value) != 0);
          // 块长度和全局权重各自恢复，不占用对象总长列。
          } else if (prev_val == "size") {
            block->size = std::stoull(element.value);
          } else if (prev_val == "globalWeight") {
            block->globalWeight = std::stoull(element.value);
          // 对象和桶标识写入块内嵌的对象记录。
          } else if (prev_val == "objName") {
            block->cacheObj.objName = element.value;
          } else if (prev_val == "bucketName") {
            block->cacheObj.bucketName = element.value;
          // 时间保留字符串，脏位转换为布尔值。
          } else if (prev_val == "creationTime") {
            block->cacheObj.creationTime = element.value;
          } else if (prev_val == "dirty") {
            block->cacheObj.dirty = (std::stoi(element.value) != 0);
          // 节点串需要拆分，标签直接透传。
          } else if (prev_val == "hosts") {
            boost::split(block->cacheObj.hostsList, element.value, boost::is_any_of("_"));
          } else if (prev_val == "etag") {
            block->cacheObj.etag = element.value;
          // 对象计费长度及所有者字段供列举使用。
          } else if (prev_val == "objSize") {
            block->cacheObj.size = std::stoull(element.value);
          } else if (prev_val == "userId") {
            block->cacheObj.user_id = element.value;
          } else if (prev_val == "displayName") {
            block->cacheObj.display_name = element.value;
          }
          // 完成一对才增加计数并切回等待名字的状态。
          j++;
          field_key= true;
          field_val = false;
          prev_val.clear();
        }
      }
      // 只有已识别对数达到聚合长度才切换块，额外字段可能影响对齐。
      if (j == num_elements) {
        i++;
        j = 0;
      }
    }
  }
  return 0;
}

/* Note: This method is not compatible for use on Ubuntu systems. */
// 复制块目录到目标头键，不复制缓存驱动中的数据。
int BlockDirectory::copy(const DoutPrefixProvider* dpp, CacheBlock* block, const std::string& copyName, const std::string& copyBucketName, optional_yield y)
{
  std::string key = build_index(block);
  // 目标偏移显式为零，省略的长度也初始化为零。
  auto copyBlock = CacheBlock{ .cacheObj = { .objName = copyName, .bucketName = copyBucketName }, .blockID = 0 };
  std::string copyKey = build_index(&copyBlock);

  try {
    boost::system::error_code ec;
    response<
      ignore_t,
      ignore_t,
      ignore_t,
      response<std::optional<int>, std::optional<int>> 
    > resp;
    request req;
    // 将复制和修改身份字段放在同一事务中。
    req.push("MULTI");
    // 目标已存在时 COPY 不替换其内容。
    req.push("COPY", key, copyKey);
    // 后续改名仍会执行，不以复制成功为前提。
    req.push("HSET", copyKey, "objName", copyName, "bucketName", copyBucketName);
    req.push("EXEC");

    // 事务结果由最后的 EXEC 回复承载。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 连接错误直接上送，未尝试撤销目标更改。
    if (ec) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 仅检查第一条事务命令的结果，零映射为缺失。
    if (std::get<0>(std::get<3>(resp).value()).value().value() == 1) {
      return 0;
    } else {
      ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "(): No values copied." << dendl;
      return -ENOENT;
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }
}

// 批量摘除目录中的块键，数据文件另由缓存驱动清理。
int BlockDirectory::del(const DoutPrefixProvider* dpp, std::vector<CacheBlock>& blocks, optional_yield y)
{
  request req;
  // 每个块按各自长度和偏移独立定位。
  for (auto block : blocks) {
    std::string key = build_index(&block);
    ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "(): index is: " << key << dendl;

    // 将摘键请求追加到同一批次。
    req.push("UNLINK", key);
  }

  try {
    boost::system::error_code ec;
    boost::redis::generic_response resp;
    // 等待通用回复，不要求每个键都实际存在。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);
    
    // 执行错误不能说明整批都未生效。
    if (ec) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 摘除单块记录并检查是否命中。
int BlockDirectory::del(const DoutPrefixProvider* dpp, CacheBlock* block, optional_yield y)
{
  std::string key = build_index(block);
  ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "(): index is: " << key << dendl;

  try {
    boost::system::error_code ec;
    request req;
    // 只影响给定块键，不改变桶中的名字。
    req.push("UNLINK", key);
    response<int> resp;
    // 取回单键摘除计数。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);
    // 先读取回复再查执行错误，零计数会直接返回缺失。
    if (!std::get<0>(resp).value()) {
      ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "(): No values deleted for key=" << key << dendl;
      return -ENOENT;
    }
    // 计数未触发早退时才上送底层错误。
    if (ec) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      std::cout << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << std::endl;
      return -ec.value();
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    std::cout << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << std::endl;
    return -EINVAL;
  }

  return 0; 
}

// 更新块哈希的一列，节点追加与脏位更新有独立编码规则。
int BlockDirectory::update_field(const DoutPrefixProvider* dpp, CacheBlock* block, const std::string& field, std::string& value, optional_yield y)
{
  int ret = -1;
  std::string key = build_index(block);

  // 存在检查按非零进入，负错误也会继续，零则跳过并原样返回。
  if ((ret = exist_key(dpp, block, y))) {
    try {
      // 节点列需要读旧值再拼接，两个请求之间允许其他写入插入。
      if (field == "hosts") { 
	/* Append rather than overwrite */
	ldpp_dout(dpp, 20) << "BlockDirectory::" << __func__ << "() Appending to hosts list." << dendl;

	boost::system::error_code ec;
	response< std::optional<std::string> > resp;
	request req;
	// 只请求要扩展的节点串。
	req.push("HGET", key, field);

        // 等待可选字符串，缺值时后面的取值会抛出异常。
    	redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

	// 读失败中止追加，不提交覆盖。
	if (ec) {
	  ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
	  return -ec.value();
	}

	/* If entry exists, it should have at least one host */
	// 默认已有节点，把拼接后的整串写回调用方参数。
	std::get<0>(resp).value().value() += "_";
	std::get<0>(resp).value().value() += value;
	value = std::get<0>(resp).value().value();
      // 脏位允许文本真假，最终保存数字形式。
      } else if (field == "dirty") { 
	int ret = -1;
	// 非法输入在 HSET 前返回参数错误。
	if ((ret = check_bool(value)) != -EINVAL) {
          bool val = (ret != 0);
	  value = std::to_string(val);
	} else {
	  ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: Invalid bool value" << dendl;
	  return -EINVAL;
	}
      }

      boost::system::error_code ec;
      response<ignore_t> resp;
      request req;
      // 包括权重在内的普通字段直接覆盖，不做数值累加。
      req.push("HSET", key, field, value);

        // 提交单字段写，期间没有重新检查块是否仍存在。
    	redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

      // 写入失败也不撤销前面对 value 的改动。
      if (ec) {
	ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
	return -ec.value();
      }

      return 0; 
    } catch (std::exception &e) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
      return -EINVAL;
    }
  // 非零返回值已进入上方分支，此处无法匹配负值。
  } else if (ret == -ENOENT) {
    ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "(): Block does not exist." << dendl;
  } else {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "(): ERROR: ret=" << ret << dendl;
  }
  
  // 未找到块时可能未写入就返回零。
  return ret;
}

// 从块记录移除一个端点，没有剩余端点时摘除整个键。
int BlockDirectory::remove_host(const DoutPrefixProvider* dpp, CacheBlock* block, std::string& value, optional_yield y)
{
  std::string key = build_index(block);

  try {
    {
      boost::system::error_code ec;
      response< std::optional<std::string> > resp;
      request req;
      // 先读取原始端点串，后续删除或覆盖都依赖此快照。
      req.push("HGET", key, "hosts");

    // 等待读取完成，不跨请求锁定该键。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

      // 读取出错时不再尝试移除。
      if (ec) {
	ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
	return -ec.value();
      }

      // 已有但为空的串返回缺失，空可选值则进入异常路径。
      if (std::get<0>(resp).value().value().empty()) {
	ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "(): No values returned." << dendl;
	return -ENOENT;
      }

      std::string result = std::get<0>(resp).value().value();
      // 使用首次子串匹配，没有检查端点分隔边界。
      auto it = result.find(value);
      // 只擦除命中的字符，未命中时保留原记录并返回缺失。
      if (it != std::string::npos) { 
	result.erase(result.begin() + it, result.begin() + it + value.size());
      } else {
	ldpp_dout(dpp, 10) << "BlockDirectory::" << __func__ << "(): Host was not found." << dendl;
	return -ENOENT;
      }

      // 只修剪首尾的一个分隔符，中间删除可能留下连续下划线。
      if (result[0] == '_') {
	result.erase(0, 1);
      } else if (result.length() && result[result.length() - 1] == '_') {
	result.erase(result.length() - 1, 1);
      }

      // 最后一个端点被移除时直接返回单键删除结果。
      if (result.length() == 0) /* Last host, delete entirely */
	return del(dpp, block, y); 

  // 还有副本时将剩余串交还调用者并用于覆盖。
  value = result;
    }

    {
      boost::system::error_code ec;
      response<ignore_t> resp;
      request req;
      // 只改节点列，保留其他块属性。
      req.push("HSET", key, "hosts", value);

    // 从读取到覆盖之间的并发追加可能被这次写入覆盖。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

      // 覆盖失败时 value 仍是本地计算的剩余串。
      if (ec) {
	ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
	return -ec.value();
      }
    }
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 给块键对应的有序集合添加或重新评分一个成员。
int BlockDirectory::zadd(const DoutPrefixProvider* dpp, CacheBlock* block, double score, const std::string& member, optional_yield y)
{
  std::string key = build_index(block);
  try {
    boost::system::error_code ec;
    request req;
    // CH 把已有成员的分值变化也计入结果。
    req.push("ZADD", key, "CH", std::to_string(score), member);

    response<std::string> resp;
    // 单独发送并读取变化数，不使用写头管线。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 传输错误直接返回负值。
    if (ec) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
    // 同分重复添加没有变化，这里按参数错误处理。
    if (std::get<0>(resp).value() != "1") {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() Response value is: " << std::get<0>(resp).value() << dendl;
      return -EINVAL;
    }

  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;

}

// 依升序排名读取块集合的一个区间。
int BlockDirectory::zrange(const DoutPrefixProvider* dpp, CacheBlock* block, int start, int stop, std::vector<std::string>& members, optional_yield y)
{
  std::string key = build_index(block);
  try {
    boost::system::error_code ec;
    request req;
    // 两个整数是成员位置，负数可从末端计数。
    req.push("ZRANGE", key, std::to_string(start), std::to_string(stop));

    response<std::vector<std::string> > resp;
    // 等待成员数组，分值不在输出中。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 读取失败时不覆盖输出。
    if (ec) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 块集合的空区间映射为参数错误。
    if (std::get<0>(resp).value().empty()) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() Empty response" << dendl;
      return -EINVAL;
    }

    // 非空页整体替换原有成员。
    members = std::get<0>(resp).value();

  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 按高分在前的顺序读取块集合。
int BlockDirectory::zrevrange(const DoutPrefixProvider* dpp, CacheBlock* block, int start, int stop, std::vector<std::string>& members, optional_yield y)
{
  std::string key = build_index(block);
  try {
    boost::system::error_code ec;
    request req;
    // 从零开始的倒序排名决定截取范围。
    req.push("ZREVRANGE", key, std::to_string(start), std::to_string(stop));

    response<std::vector<std::string> > resp;
    // 等待倒序成员列表返回。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 执行错误先于空结果判断。
    if (ec) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 倒序查询同样要求至少有一项命中。
    if (std::get<0>(resp).value().empty()) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() Empty response" << dendl;
      return -EINVAL;
    }

    // 保持 Redis 的倒序排列交付结果。
    members = std::get<0>(resp).value();

  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 从块有序集合移除一个成员。
int BlockDirectory::zrem(const DoutPrefixProvider* dpp, CacheBlock* block, const std::string& member, optional_yield y)
{
  std::string key = build_index(block);
  try {
    boost::system::error_code ec;
    request req;
    // 删除按成员匹配，不需要传原分值。
    req.push("ZREM", key, member);
    response<std::string> resp;

    // 等待实际移除数，区分命中和重复删除。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 执行错误按底层错误码上送。
    if (ec) {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 未移除一项时用参数错误表示。
    if (std::get<0>(resp).value() != "1") {
      ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() Response is: " << std::get<0>(resp).value() << dendl;
      return -EINVAL;
    }

  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "BlockDirectory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 发送积累的目录命令，单次管线执行没有 MULTI 和 EXEC 的事务语义。
int Pipeline::execute(const DoutPrefixProvider* dpp, optional_yield y)
{
  boost::redis::generic_response resp;
  try {
    boost::system::error_code ec;
    // 发送前关闭收集模式，失败时也不会自动重新开启。
    pipeline_mode = false;
    // 等待整批响应，未逐条检查 HSET 和 ZADD 的返回值。
    redis_exec_connection_pool(dpp, redis_pool, conn, ec, req, resp, y);

    // 执行失败不回滚已生效的命令，写头调用点也未接收此返回值。
    if (ec) {
      ldpp_dout(dpp, 0) << "Directory::" << __func__ << "() ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  // 标准异常转换为参数错误，这里不自动重放请求。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "Directory::" << __func__ << "() ERROR: " << e.what() << dendl;
    return -EINVAL;
  }
  return 0;
}

} } // namespace rgw::d4n
