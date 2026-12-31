#pragma once

#include <aio.h>
#include <filesystem>
#include <optional>
#include <system_error>
#include <boost/redis/connection.hpp>

#include "common/async/completion.h"
#include "rgw_common.h"
#include "rgw_cache_driver.h"

namespace rgw { namespace cache { 

namespace net = boost::asio;
namespace fs = std::filesystem;
using boost::redis::config;
using boost::redis::connection;
using boost::redis::request;
using boost::redis::response;
using boost::redis::ignore_t;

// 以带分区前缀的 Redis 哈希保存缓存条目，正文和属性共享字段空间。
class RedisDriver : public CacheDriver {
  public:
    // 复制分区信息并将本地计数置零，连接使用调用方提供的事件循环。
    RedisDriver(net::io_context& io_context, Partition& _partition_info) : partition_info(_partition_info),
								           free_space(0), 
								           outstanding_write_size(0)
    {
      // 为连接分配串行执行器，派发到该执行器的操作依次执行。
      conn = std::make_shared<connection>(boost::asio::make_strand(io_context));
    }
    // 析构函数没有显式取消连接，需要停止后台任务时应调用 shutdown。
    virtual ~RedisDriver() {}

    /* Partition */
    // 返回分区副本，调用方修改副本不会改变后续键前缀。
    virtual Partition get_current_partition_info(const DoutPrefixProvider* dpp) override { return partition_info; }
    // 按本机可见的数据目录估算扣除预留量后的可用字节数，探测失败返回零。
    virtual uint64_t get_free_space(const DoutPrefixProvider* dpp, optional_yield y) override;

    // 规范化键前缀并启动后台连接任务，返回零时连接仍可能尚未建立。
    virtual int initialize(const DoutPrefixProvider* dpp) override;
    // 写入提供的属性和非空正文，正文长度取自缓冲区。
    virtual int put(const DoutPrefixProvider* dpp, const std::string& key, const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, optional_yield y) override;
    // 按 cost 申请在途额度，用 id 区分返回列表中的各次操作。
    virtual rgw::AioResultList put_async(const DoutPrefixProvider* dpp, optional_yield y, rgw::Aio* aio, const std::string& key, const bufferlist& bl, uint64_t len, 
                                          const rgw::sal::Attrs& attrs, uint64_t cost, uint64_t id) override;
    // 读取整个哈希并追加正文、插入属性，调用方传入的范围不会裁剪结果。
    virtual int get(const DoutPrefixProvider* dpp, const std::string& key, off_t offset, uint64_t len, bufferlist& bl, rgw::sal::Attrs& attrs, optional_yield y) override;
    // 异步读取完整正文字段，返回的是当前可收取的完成项。
    virtual rgw::AioResultList get_async(const DoutPrefixProvider* dpp, optional_yield y, rgw::Aio* aio, const std::string& key, off_t ofs, uint64_t len, uint64_t cost, uint64_t id) override;
    // 先读旧正文再写拼接结果，并发追加需要调用方协调。
    virtual int append_data(const DoutPrefixProvider* dpp, const::std::string& key, const bufferlist& bl_data, optional_yield y) override;
    // 删除整个条目，按删除前的正文字节数调整本地计数。
    virtual int delete_data(const DoutPrefixProvider* dpp, const::std::string& key, optional_yield y) override;
    // 在同一分区内改键名，目标键已有的内容可能被覆盖。
    virtual int rename(const DoutPrefixProvider* dpp, const::std::string& oldKey, const::std::string& newKey, optional_yield y) override;
    // 批量设置至少一个字段，同名字段会被覆盖。
    virtual int set_attrs(const DoutPrefixProvider* dpp, const std::string& key, const rgw::sal::Attrs& attrs, optional_yield y) override;
    // 读取除 data 外的字段，保留输出映射中已存在的同名值。
    virtual int get_attrs(const DoutPrefixProvider* dpp, const std::string& key, rgw::sal::Attrs& attrs, optional_yield y) override;
    // 更新和设置共用写入路径，无需字段预先存在。
    virtual int update_attrs(const DoutPrefixProvider* dpp, const std::string& key, const rgw::sal::Attrs& attrs, optional_yield y) override;
    // 批量删除时属性名和值都会作为字段名发出，调用方需注意误删风险。
    virtual int delete_attrs(const DoutPrefixProvider* dpp, const std::string& key, rgw::sal::Attrs& del_attrs, optional_yield y) override;
    // 写单个哈希字段，接口没有禁止使用正文保留名 data。
    virtual int set_attr(const DoutPrefixProvider* dpp, const std::string& key, const std::string& attr_name, const std::string& attr_val, optional_yield y) override;
    // 仅在取得非空字段值时填充输出字符串。
    virtual int get_attr(const DoutPrefixProvider* dpp, const std::string& key, const std::string& attr_name, std::string& attr_val, optional_yield y) override;
    // 将取消动作派发给连接执行器，返回时不保证所有回调都已结束。
    void shutdown();

    // 该实现直接报告成功，不枚举缓存也不调用对象或块恢复回调。
    virtual int restore_blocks_objects(const DoutPrefixProvider* dpp, ObjectDataCallback obj_func, BlockDataCallback block_func) override { return 0; }
  private:
    // 后台任务和请求共享连接，避免派发后因局部引用释放而提前销毁。
    std::shared_ptr<connection> conn;
    // 保存当前分区的键前缀和容量预留配置。
    Partition partition_info;
    // 同步增删正文时调整的无符号字节计数，从零扣减可回绕，空间查询另行探测。
    uint64_t free_space;
    // 初始化为零，本实现没有用它跟踪在途写入，异步额度由 Aio 管理。
    uint64_t outstanding_write_size;

  // 查询服务端配置的目录，缺少有效路径时返回空值。
  std::optional<fs::path> resolve_valkey_data_dir(const DoutPrefixProvider* dpp, optional_yield y) const;

    // 将一次异步命令的请求和响应保留到完成处理结束。
    struct redis_response {
      // 命令负载还供完成回调辨别是否追加正文。
      request req;
      // 通用响应保存返回节点，读路径取首节点的值。
      boost::redis::generic_response resp;
    };

    // 读写共用完成处理器，负责把结果交还给原限流器。
    struct redis_aio_handler { 
      // 借用提交方的限流器，它必须存活到最后一次归还。
      rgw::Aio* throttle = nullptr;
      // 引用限流器已登记的在途结果，归还后不可继续使用。
      rgw::AioResult& r;
      // 通过共享所有权让请求和响应跨越异步执行阶段。
      std::shared_ptr<redis_response> s;

      /* Read Callback */
      // 按完成错误码填写结果，忽略回调传入的字节数。
      void operator()(auto ec, auto) const {
        // 失败时保存负错误码，控制流仍会继续检查命令负载。
        if (ec.failed()) {
	  r.result = -ec.value();
        } else {
	  // 无执行错误时先记成功，这里没有单独检查写命令的返回节点。
	  r.result = 0;
        }

        /* Only append data for GET call */
        // 在整个负载中搜索 HGET，写入的键或值包含该串也可能匹配。
        if (s->req.payload().find("HGET") != std::string::npos) {
	  // 即使执行失败仍尝试取首节点，若取值抛异常就到不了下方的归还步骤。
	  r.data.append((s->resp).value().at(0).value);
        }

	// 把在途项移入完成队列并释放额度，等待者可据此继续提交。
	throttle->put(r);
      }
    };

    // 生成读取正文的启动函数，必须提供可用的协程上下文。
    Aio::OpFunc redis_read_op(optional_yield y, std::shared_ptr<connection> conn, off_t read_ofs, off_t read_len, const std::string& key);
    // 生成写入哈希的启动函数，引用的缓冲区、属性和键须保持到命令构造完毕。
    Aio::OpFunc redis_write_op(optional_yield y, std::shared_ptr<connection> conn, const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, const std::string& key);
};

} } // namespace rgw::cache
