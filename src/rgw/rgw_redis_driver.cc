#include <iomanip>  // for std::quoted

#include <boost/algorithm/string.hpp>
#include <boost/redis/src.hpp>
#include <boost/asio/detached.hpp>

#include "common/dout.h" 
#include "common/async/blocked_completion.h"
#include "rgw_redis_driver.h"

namespace rgw { namespace cache {

// 把存储层属性展开为 Redis 哈希写入所需的交替参数序列。
std::vector<std::string> build_attrs(const rgw::sal::Attrs& binary)
{
  std::vector<std::string> values;

  /* Convert to vector */
  // 没有属性时返回空序列，正文写入方仍可追加 data 字段。
  if (!binary.empty()) {
    // 每轮连续追加一个字段名和对应的二进制内容。
    for (auto attrs = binary.begin(); attrs != binary.end(); ++attrs) {
      values.push_back(attrs->first);
      // 用带长度的字符串承载缓冲区字节，不按零字符截断。
      values.push_back(attrs->second.to_str());
    }
  }

  return values;
}

// initiate a call to async_exec() on the connection's executor
// 在连接所属执行器上发起命令，避免提交方直接跨执行器操作连接。
struct initiate_exec {
  // 启动对象暂时持有连接，派发后由闭包和完成处理器接续持有。
  std::shared_ptr<boost::redis::connection> conn;

  // 向异步启动框架声明连接使用的执行器类型。
  using executor_type = boost::redis::connection::executor_type;
  // 选择构造连接时绑定的串行执行器。
  executor_type get_executor() const noexcept { return conn->get_executor(); }
  
  // 接收完成令牌生成的处理器，借用调用方的命令和响应存储。
  template <typename Handler, typename Response>
  void operator()(Handler handler, const boost::redis::request& req, Response& resp)
  {
    // 让完成处理器持有连接，直到异步操作结束。
    auto h = boost::asio::consign(std::move(handler), conn);
    // 在目标执行器上可直接启动，否则将闭包排队。
    return boost::asio::dispatch(get_executor(),
        // 请求和响应按引用捕获，调用方须让两者跨越派发和执行阶段。
        [c=conn, &req, &resp, h=std::move(h)] () mutable {
          // 将完成处理器移交给连接，此处返回只表示启动调用结束。
          return c->async_exec(req, resp, std::move(h));
        });
  } 
};

// 统一协程等待与线程阻塞两种令牌的异步启动方式。
template <typename Response, typename CompletionToken>
auto async_exec(std::shared_ptr<connection> conn,
                const boost::redis::request& req,
                Response& resp, CompletionToken&& token)
{
  // 声明完成时传递错误码和字节数，具体等待方式由令牌决定。
  return boost::asio::async_initiate<CompletionToken,
         void(boost::system::error_code, std::size_t)>(
      // 把连接交给启动对象，原请求和响应继续由外层持有。
      initiate_exec{std::move(conn)}, token, req, resp);
}

// 使调用方在命令完成后才能读取响应，并通过 ec 接收执行错误。
template <typename... Types>
void redis_exec(std::shared_ptr<connection> conn,
                boost::system::error_code& ec,
                const boost::redis::request& req,
                boost::redis::response<Types...>& resp, optional_yield y)
{
  // 有协程上下文时挂起当前协程，让执行线程继续处理其他工作。
  if (y) {
    auto yield = y.get_yield_context();
    // 恢复后由调用方先检查错误码，再读取响应内容。
    async_exec(std::move(conn), req, resp, yield[ec]);
  } else {
    // 无协程时阻塞调用线程，连接执行器仍须能推进异步任务。
    async_exec(std::move(conn), req, resp, ceph::async::use_blocked[ec]);
  }
}

// 查询服务端的数据目录，供后续在网关进程所在环境中探测空间。
std::optional<fs::path> RedisDriver::resolve_valkey_data_dir(const DoutPrefixProvider* dpp, optional_yield y) const
{
  try {
    boost::system::error_code ec;
    response<std::vector<std::string>> resp;
    request req;
    // 请求配置项 dir，期望应答按配置名和值排列。
    req.push("CONFIG", "GET", "dir");

    // 等待配置查询完成，再从第一条命令的响应取值。
    redis_exec(conn, ec, req, resp, y);

    // 执行出错时无法确定探测目录，返回空结果。
    if (ec) {
      ldpp_dout(dpp, 5) << "RedisDriver::" << __func__
                        << "(): failed to execute CONFIG GET dir: " << ec.message()
                        << dendl;
      return std::nullopt;
    }

    // 只有一条查询命令，取其返回的字符串序列。
    const auto& entries = std::get<0>(resp);
    std::clog << "MK| OK " << __FILE__ << " :" << __LINE__ << " | " << __func__ << "(): entries.value().size()=" << entries.value().size() << std::endl;
    // 少于两个元素就没有可用的配置值。
    if (entries.value().size() < 2) {
      ldpp_dout(dpp, 5) << "RedisDriver::" << __func__
                        << "(): unexpected CONFIG GET dir response size=" << entries.value().size()
                        << dendl;
      return std::nullopt;
    }

    // 首项为配置名，第二项才是待探测的目录。
    const fs::path dir_path(entries.value()[1]);
    std::clog << "MK| OK " << __FILE__ << " :" << __LINE__ << " | " << __func__ << "(): dir_path=" << std::quoted(dir_path.string()) << std::endl;
    // 空路径不能作为文件系统探测目标。
    if (dir_path.empty()) {
      ldpp_dout(dpp, 5) << "RedisDriver::" << __func__
                        << "(): CONFIG GET dir returned empty path" << dendl;
      return std::nullopt;
    }

    // 这里只确认路径非空，是否能在本机访问留给空间查询判断。
    return dir_path;
  // 响应取值或路径构造抛出异常时也按目录不可用处理。
  } catch (const std::exception& e) {
    ldpp_dout(dpp, 0) << "RedisDriver::" << __func__
                      << "(): exception while resolving data dir: " << e.what()
                      << dendl;
  }

  return std::nullopt;
}

// 估算数据目录所在文件系统可用于缓存的字节数。
uint64_t RedisDriver::get_free_space(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 每次从服务端查询目录，不依赖增删操作维护的本地计数。
  auto data_dir = resolve_valkey_data_dir(dpp, y);
  // 获取目录失败时报告零可用空间。
  if (!data_dir) {
    ldpp_dout(dpp, 0) << __func__ << "(): ERROR: could not resolve redis data dir" << dendl;
    return 0;
  }

  // 使用服务端给出的路径，依赖网关本机能看到对应的文件系统。
  const fs::path redis_probe_path = *data_dir;
  ldpp_dout(dpp, 20) << __func__ << "(): redis path = " << std::quoted(redis_probe_path.string()) << dendl;

  std::error_code ec;
  // 读取当前进程可用的文件系统空间，单位为字节。
  fs::space_info space = fs::space(redis_probe_path, ec);
  // 本机无法探测路径时同样返回零，调用方无法据此区分磁盘已满。
  if (ec) {
    ldpp_dout(dpp, 0) << __func__ << "(): ERROR: unable to stat redis path "
                      << std::quoted(redis_probe_path.string()) << " : " << ec.message() << dendl;
    return 0;
  }

  ldpp_dout(dpp, 20) << __func__ << "(): redis partition space.available=" << space.available
                     << ", partition_info.reserve_size=" << partition_info.reserve_size << dendl;

  // 先比较再扣除预留字节数，避免无符号减法下溢。
  return (space.available < partition_info.reserve_size) ? 0 : (space.available - partition_info.reserve_size);
}

// 准备分区前缀和 Redis 连接配置，然后启动后台连接任务。
int RedisDriver::initialize(const DoutPrefixProvider* dpp)
{
  // 调用方须提供非空位置，补齐分隔符以便直接拼接逻辑键。
  if (partition_info.location.back() != '/') {
    partition_info.location += "/";
  }

  // 读取一级数据缓存端点，分区位置只用于构造键。
  std::string address = dpp->get_cct()->_conf->rgw_d4n_l1_datacache_address;

  config cfg;
  // 按首个冒号拆分主机和端口，依赖配置采用主机名加端口的形式。
  cfg.addr.host = address.substr(0, address.find(":"));
  cfg.addr.port = address.substr(address.find(":") + 1, address.length());
  // 指定服务端可识别的连接名称。
  cfg.clientname = "RedisDriver";

  // 这里只检查拆出的两段是否为空，没有验证端口数值或分隔符是否存在。
  if (!cfg.addr.host.length() || !cfg.addr.port.length()) {
    ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): Endpoint was not configured correctly." << dendl;
    // 地址分量为空时在启动后台任务前返回地址错误。
    return -EDESTADDRREQ;
  }

  // 后台运行任务持有连接，分离的完成处理不会把连接结果同步返回。
  conn->async_run(cfg, {}, net::consign(net::detached, conn));

  // 返回零表示已发起任务，不能据此判定服务端已就绪。
  return 0;
}

// 将属性和非空正文合并到同一个缓存哈希。
int RedisDriver::put(const DoutPrefixProvider* dpp, const std::string& key, const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, optional_yield y) 
{
  // 加上分区前缀，使各读写入口使用相同的物理键。
  std::string entry = partition_info.location + key;

  /* Every set will be treated as new */
  try {
    boost::system::error_code ec;
    response<ignore_t> resp;
    // 先收集属性对，再决定是否附加正文。
    auto redisAttrs = build_attrs(attrs);

    // 按缓冲区实际长度判断，传入的 len 不参与截取。
    if (bl.length()) {
      // 保留字段 data 存放正文，空缓冲区会跳过这对参数。
      redisAttrs.push_back("data");
      // 将整段二进制正文复制到命令参数中。
      redisAttrs.push_back(bl.to_str());
    }

    request req;
    // 一条 HSET 只覆盖列出的字段，不会清除旧哈希中的其他属性。
    req.push_range("HSET", entry, redisAttrs);

    // 等待执行结果，忽略新增字段数量。
    redis_exec(conn, ec, req, resp, y);

    // 执行失败时直接返回负错误码，不扣本地空间计数。
    if (ec) {
      ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  // 组装或执行命令发生标准异常时返回参数错误。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  // 按整段正文字节扣减，覆盖旧值也未抵扣原长度，计数可能回绕。
  this->free_space -= bl.length();
  return 0;
}

// 读取整个缓存条目，在本地将正文和属性分流。
int RedisDriver::get(const DoutPrefixProvider* dpp, const std::string& key, off_t offset, uint64_t len, bufferlist& bl, rgw::sal::Attrs& attrs, optional_yield y) 
{
  // 用写入时相同的前缀还原物理键。
  std::string entry = partition_info.location + key;
  
  /* Retrieve existing values from cache */
  try {
    boost::system::error_code ec;
    response< std::optional<std::map<std::string, std::string>> > resp;
    request req;
    // HGETALL 拉取全部字段，offset 和 len 不参与范围选择。
    req.push("HGETALL", entry);

    // 等待响应填充完毕再访问字段映射。
    redis_exec(conn, ec, req, resp, y);

    // 命令执行失败时直接返回，输出缓冲区尚未改动。
    if (ec) {
      ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 返回空映射视为缓存未命中，非空映射不要求一定含有正文。
    if (std::get<0>(resp).value().value().empty()) {
      ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): No values returned." << dendl;
      return -ENOENT;
    }

    // 逐项处理哈希，字段名决定数据写入哪个输出。
    for (auto const& it : std::get<0>(resp).value().value()) {
      // 保留字段只追加到正文缓冲区，原有内容不清空。
      if (it.first == "data") {
	bl.append(it.second);
      } else {
	// 其余字段逐一转回存储层的二进制属性。
	buffer::list bl_value;
	bl_value.append(it.second);
	// 插入保留输出映射已有的同名值。
	attrs.insert({it.first, bl_value});
	// 释放局部引用，已插入的属性仍持有对应字节。
	bl_value.clear();
      }
    }
  // 解包或复制异常时返回参数错误，已追加的数据不会撤销。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 在客户端拼接新旧正文，两次独立命令之间可能插入其他写入。
int RedisDriver::append_data(const DoutPrefixProvider* dpp, const::std::string& key, const bufferlist& bl_data, optional_yield y) 
{
  // 旧字段为空字符串时从空前缀开始拼接。
  std::string value = "";
  // 读和写必须使用同一个带分区前缀的键。
  std::string entry = partition_info.location + key;

  try {
    {
      boost::system::error_code ec;
      response< std::optional<std::string> > resp;
      request req;
      // 仅读取正文，其他属性无需参与拼接。
      req.push("HGET", entry, "data");

      // 等到旧值返回才能组装后续写入。
      redis_exec(conn, ec, req, resp, y);

      // 读取出错就终止，不能用新片段覆盖未知的旧正文。
      if (ec) {
	ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << ec.what() << dendl;
	return -ec.value();
      }

      // 空字符串可以继续追加，缺失字段的空可选值则会在取值时抛异常。
      if (std::get<0>(resp).value().value().empty()) {
	ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): No data entry found." << dendl;
      } else {
	// 复制旧正文，使其在读取响应销毁后仍可使用。
	value = std::get<0>(resp).value().value();
      }
    }

    {
      /* Append to existing value or set as new value */
      boost::system::error_code ec;
      response<ignore_t> resp;
      // 将新片段拼到旧正文末尾，生成完整替换值。
      std::string newVal = value + bl_data.to_str();

      request req;
      // 只覆盖正文字段，没有对读取后发生的并发修改做版本检查。
      req.push("HSET", entry, "data", newVal);

      // 等待整段覆盖完成后再更新本地计数。
      redis_exec(conn, ec, req, resp, y);

      // 写入报错时返回负错误码，本层不会重放追加。
      if (ec) {
	ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << ec.what() << dendl;
	return -ec.value();
      }
    }
  // 读取空可选值或组装新值等异常统一返回参数错误。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  // 这里只扣本次追加的字节数，旧正文已经包含在替换值中。
  this->free_space -= bl_data.length();
  return 0;
}

// 在同一事务中读取删除前的正文长度并移除整个缓存键。
int RedisDriver::delete_data(const DoutPrefixProvider* dpp, const::std::string& key, optional_yield y) 
{
  // 用分区键同时定位长度查询和删除操作。
  std::string entry = partition_info.location + key;
  response<int> resp;

  try {
    boost::system::error_code ec;
    // 前三项忽略事务开启及排队回复，第四项接收两条命令的执行结果。
    response<
      ignore_t,
      ignore_t,
      ignore_t,
      response<std::optional<int>, std::optional<int>>
    > resp;
    request req;
    // 开启事务，将测量和删除放到同一次执行中。
    req.push("MULTI");
    // 先取得正文字节数，键或字段不存在时长度为零。
    req.push("HSTRLEN", entry, "data");
    // 删除整个哈希，包括未计入正文长度的属性。
    req.push("DEL", entry);
    // 请求服务端连续执行已排队的两条命令。
    req.push("EXEC");

    // 等待事务回复，避免将排队成功误当作删除完成。
    redis_exec(conn, ec, req, resp, y);

    // 执行报错时不读取事务结果，也不调整本地计数。
    if (ec) {
      ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 只取 EXEC 首项的字节数加回计数，没有核对第二项的删除数量。
    this->free_space += std::get<0>(std::get<3>(resp).value()).value().value();
  // 解包事务结果失败会返回参数错误，此时服务端可能已完成删除。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0; 
}

// 将整个缓存哈希改名，正文和属性随键一起迁移。
int RedisDriver::rename(const DoutPrefixProvider* dpp, const::std::string& oldKey, const::std::string& newKey, optional_yield y) {
  // 源键和目标键都限定在当前分区前缀下。
  std::string entry = partition_info.location + oldKey;
  std::string newEntry = partition_info.location + newKey;

  try {
    boost::system::error_code ec;
    request req;
    response<boost::redis::ignore_t> resp;
    // 由服务端执行改名，目标已存在时会被替换。
    req.push("RENAME", entry, newEntry);

    // 等待改名命令完成，这条路径不调整本地容量计数。
    redis_exec(conn, ec, req, resp, y);

    // 执行失败时直接返回负错误码，没有自动重试。
    if (ec) {
      return -ec.value();
    }
  // 命令构造或执行抛出的标准异常统一映射为参数错误。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 取回全部字段后在本地过滤正文，仅向调用方交付属性。
int RedisDriver::get_attrs(const DoutPrefixProvider* dpp, const std::string& key, rgw::sal::Attrs& attrs, optional_yield y) 
{
  // 使用与正文读写相同的分区键来定位哈希。
  std::string entry = partition_info.location + key;

  try {
    boost::system::error_code ec;
    response< std::optional<std::map<std::string, std::string>> > resp;
    request req;
    // 即使只需属性，服务端仍会返回正文字段。
    req.push("HGETALL", entry);

    // 等到响应可读后再检查执行状态。
    redis_exec(conn, ec, req, resp, y);

    // 执行报错时不向输出映射插入字段。
    if (ec) {
      ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 空哈希按缓存未命中返回，只有正文的哈希仍可通过此检查。
    if (std::get<0>(resp).value().value().empty()) {
      ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): No values returned." << dendl;
      return -ENOENT;
    }

    // 遍历返回的字段对，逐个恢复为存储层属性。
    for (auto const& it : std::get<0>(resp).value().value()) {
      // 跳过保留字段，避免把正文作为普通属性返回。
      if (it.first != "data") { /* Ignore data */
	buffer::list bl_value;
	// 按原始字节恢复属性值，保留其中的零字节。
	bl_value.append(it.second);
	// 插入时不覆盖调用方已提供的同名属性。
	attrs.insert({it.first, bl_value});
	// 清理局部缓冲区，已插入的副本仍持有数据。
	bl_value.clear();
      }
    }
  // 取值或转换异常返回参数错误，此前已插入的属性不会回滚。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 用一条哈希写命令合并一批属性，未列出的字段保持不变。
int RedisDriver::set_attrs(const DoutPrefixProvider* dpp, const std::string& key, const rgw::sal::Attrs& attrs, optional_yield y) 
{
  // 空集合无法组成字段和值的参数对，直接拒绝。
  if (attrs.empty())
    return -EINVAL;
      
  // 将属性定位到当前分区内的缓存条目。
  std::string entry = partition_info.location + key;

  /* Every attr set will be treated as new */
  try {
    boost::system::error_code ec;
    response<ignore_t> resp;
    request req;
    // 展开名称和值，顺序须与 HSET 的成对参数一致。
    auto redisAttrs = build_attrs(attrs);

    // 同名字段由服务端覆盖，缺少的字段会新建。
    req.push_range("HSET", entry, redisAttrs);

    // 等待批量写完成，不使用服务端返回的新增字段数。
    redis_exec(conn, ec, req, resp, y);

    // 执行报错时把负错误码交还调用方。
    if (ec) {
      ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  // 属性展开或发送期间的标准异常转换为参数错误。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 更新已有属性也允许增加字段，沿用批量设置的空集合检查。
int RedisDriver::update_attrs(const DoutPrefixProvider* dpp, const std::string& key, const rgw::sal::Attrs& attrs, optional_yield y) 
{
  return set_attrs(dpp, key, attrs, y);
}

// 将删除集合展开为 HDEL 的参数列表。
int RedisDriver::delete_attrs(const DoutPrefixProvider* dpp, const std::string& key, rgw::sal::Attrs& del_attrs, optional_yield y) 
{
  // 删除范围限于当前分区下的这个哈希。
  std::string entry = partition_info.location + key;

  try {
    boost::system::error_code ec;
    response<ignore_t> resp;
    // 此处复用写入用的展开方式，结果交替包含属性名和属性值。
    auto redisAttrs = build_attrs(del_attrs);

    request req;
    // HDEL 把每个参数都当字段名，属性值与其他字段同名时也会删除该字段。
    req.push_range("HDEL", entry, redisAttrs);

    // 等待命令结束，忽略实际删除的字段数量。
    redis_exec(conn, ec, req, resp, y);

    // 执行失败时返回负错误码，本层不补发删除命令。
    if (ec) {
      ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  // 构造或执行删除命令时的异常折算为参数错误。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << e.what() << dendl;
    return -EINVAL;
  }
  
  return 0;
}

// 读取一个非空字段，成功之前保持调用方的输出值不变。
int RedisDriver::get_attr(const DoutPrefixProvider* dpp, const std::string& key, const std::string& attr_name, std::string& attr_val, optional_yield y) 
{
  // 在分区键下查找字段，响应中的可选值用于表示空回复。
  std::string entry = partition_info.location + key;
  response< std::optional<std::string> > resp;

  try {
    boost::system::error_code ec;
    request req;
    // 直接按调用方的字段名发起单字段读取。
    req.push("HGET", entry, attr_name);

    // 等待命令结束后才能解包可选值。
    redis_exec(conn, ec, req, resp, y);

    // 执行层失败优先返回，避免继续访问响应。
    if (ec) {
      ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << ec.what() << dendl;
      return -ec.value();
    }

    // 有值但长度为零才走此分支，缺失字段的空可选值会在取值时抛异常。
    if (std::get<0>(resp).value().value().empty()) {
      ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): No value returned." << dendl;
      return -ENOENT;
    }
  // 包括空可选值在内的标准异常都返回参数错误。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << e.what() << dendl;
    return -EINVAL;
  }
  
  // 通过非空检查后才复制字段内容给调用方。
  attr_val = std::get<0>(resp).value().value();
  return 0;
}

// 向缓存哈希写入单个字段，保留其他字段。
int RedisDriver::set_attr(const DoutPrefixProvider* dpp, const std::string& key, const std::string& attr_name, const std::string& attr_val, optional_yield y) 
{
  // 组合分区前缀与逻辑键，属性名作为独立参数传递。
  std::string entry = partition_info.location + key;
    
  /* Every attr set will be treated as new */
  try {
    boost::system::error_code ec;
    response<ignore_t> resp;
    request req;
    // 直接写入字符串值，不检查字段是否已存在。
    req.push("HSET", entry, attr_name, attr_val);

    // 等待命令执行，不区分新建字段与覆盖旧值。
    redis_exec(conn, ec, req, resp, y);

    // 写入执行失败时向上传递负错误码。
    if (ec) {
      ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << ec.what() << dendl;
      return -ec.value();
    }
  // 命令构造和执行异常统一返回参数错误。
  } catch (std::exception &e) {
    ldpp_dout(dpp, 0) << "RedisDriver::" << __func__ << "(): ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 构造限流器获准提交后调用的读操作，读取单位是整个 data 字段。
Aio::OpFunc RedisDriver::redis_read_op(optional_yield y, std::shared_ptr<connection> conn,
                                 off_t read_ofs, off_t read_len, const std::string& key)
{
  // 按值保留协程和连接，借用的键只需在启动函数组装命令时有效。
  return [y, conn, &key] (Aio* aio, AioResult& r) mutable {
    using namespace boost::asio;
    // 此路径直接取协程上下文，没有同步阻塞的后备分支。
    yield_context yield = y.get_yield_context();
    // 取提交协程的执行器，让完成处理回到相同执行环境。
    auto ex = yield.get_executor();

    // TODO: Make unique pointer once support is added
    // 在堆上保存命令和应答，启动函数返回后由回调继续持有。
    auto s = std::make_shared<RedisDriver::redis_response>();
    auto& resp = s->resp;
    auto& req = s->req;
    // HGET 不携带偏移和长度，无法在此处截取请求范围。
    req.push("HGET", key, "data");

    // 提交后由绑定的处理器填写结果并归还额度，当前调用不等待响应。
    conn->async_exec(req, resp, bind_executor(ex, RedisDriver::redis_aio_handler{aio, r, s}));
  };
}

// 构造异步写操作，启动时将借用的输入复制到命令负载中。
Aio::OpFunc RedisDriver::redis_write_op(optional_yield y, std::shared_ptr<connection> conn,
                                 const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, const std::string& key)
{
  // 缓冲区、属性及分区键都按引用捕获，限流器须在这些对象失效前启动操作。
  return [y, conn, &bl, &attrs, &key] (Aio* aio, AioResult& r) mutable {
    using namespace boost::asio;
    // 取提交协程的执行器以安排完成回调。
    yield_context yield = y.get_yield_context();
    auto ex = yield.get_executor();

    // 将属性展开为哈希写入所需的参数对。
    auto redisAttrs = build_attrs(attrs);

    // 按实际缓冲区判断是否附带正文，空正文不会清除原字段。
    if (bl.length()) {
      redisAttrs.push_back("data");
      // 写入完整缓冲区，不按传入的 len 截断。
      redisAttrs.push_back(bl.to_str());
    }

    // TODO: Make unique pointer once support is added
    // 由完成处理器共享持有本次写命令的请求和响应。
    auto s = std::make_shared<RedisDriver::redis_response>();
    auto& resp = s->resp;
    auto& req = s->req;
    // 用同一条命令写入所有已组装的字段。
    req.push_range("HSET", key, redisAttrs);

    // 仅提交异步写，最终状态由回调写入限流器提供的结果槽。
    conn->async_exec(req, resp, bind_executor(ex, RedisDriver::redis_aio_handler{aio, r, s}));
  };
}

// 通过限流器安排缓存读，同时收取此前已经完成的结果。
rgw::AioResultList RedisDriver::get_async(const DoutPrefixProvider* dpp, optional_yield y, rgw::Aio* aio, const std::string& key, off_t ofs, uint64_t len, uint64_t cost, uint64_t id) 
{
  // Redis 使用带分区前缀的物理键。
  std::string entry = partition_info.location + key;
  rgw_raw_obj r_obj;
  // 完成项保留调用方的逻辑键，便于与上层请求对应。
  r_obj.oid = key;

  // 限流器按 cost 控制在途额度并记录 id，超过窗口时可直接产生失败项。
  return aio->get(r_obj, redis_read_op(y, conn, ofs, len, entry), cost, id);
}

// 将缓存写交给限流器，返回列表可能尚不包含本次写。
rgw::AioResultList RedisDriver::put_async(const DoutPrefixProvider* dpp, optional_yield y, rgw::Aio* aio, const std::string& key, const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, uint64_t cost, uint64_t id) {
  // 物理键在当前栈帧中构造，启动函数在 get 返回前使用它。
  std::string entry = partition_info.location + key;
  rgw_raw_obj r_obj;
  // 结果中的对象标识不带分区前缀。
  r_obj.oid = key;

  // 提交时登记代价和标识，实际完成后由回调交还在途项。
  return aio->get(r_obj, redis_write_op(y, conn, bl, len, attrs, entry), cost, id);
} 

// 请求停止连接的后台工作，调用本身不等待取消完成。
void RedisDriver::shutdown()
{
  // call cancel() on the connection's executor
  // 按值捕获连接以跨越排队时间，在连接执行器上调用取消。
  boost::asio::dispatch(conn->get_executor(), [c = conn] { c->cancel(); });
}
} } // namespace rgw::cache
