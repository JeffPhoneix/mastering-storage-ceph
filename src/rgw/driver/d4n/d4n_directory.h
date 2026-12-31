#pragma once

#include "rgw_common.h"
#include "rgw_asio_thread.h"

#include <boost/asio/detached.hpp>
#include <boost/redis/connection.hpp>
#include <boost/version.hpp>
#include <condition_variable>
#include <deque>
#include <memory>
#include <concepts>

namespace rgw { namespace d4n {

// 块字段编码器只依赖尾部追加，单块用向量，批量写用链表。
template<typename T>
  concept SeqContainer = requires(T& t, typename T::value_type v) {
      t.push_back(v);
  };

using boost::redis::connection;
// 池中只保留空闲连接，借出的连接由执行请求的一方持有。
class RedisPool {
public:
    // 先按配置数量分配连接，首次借用时才启动网络操作。
    RedisPool(boost::asio::io_context* ioc, const boost::redis::config& cfg, std::size_t size)
        :  m_ioc(ioc),m_cfg(cfg) {
        // 每轮创建一条可独立调度的连接。
        for (std::size_t i = 0; i < size; ++i) {
            // Each connection gets its own strand
            // 同一连接的发起操作在自己的串行执行器上运行。
            auto strand = boost::asio::make_strand(*m_ioc);
            auto conn = std::make_shared<connection>(strand);
            m_pool.push_back(conn);
        }
    }

    // 析构时向仍在队列中的连接请求取消。
    ~RedisPool() {
      cancel_all();
    }

    // 借用会阻塞线程直到有空闲项，池大小为零时没有初始可借项。
    std::shared_ptr<connection> acquire(const DoutPrefixProvider* dpp = nullptr) {
        // 同一把锁串行化首次启动、检查队列和取走队首。
        std::unique_lock<std::mutex> lock(m_aquire_release_mtx);

	// 只有首个借用者负责启动整池，后续借用直接看队列。
	if (!m_is_pool_connected) {
		// 每个后台运行操作都用 consign 持有连接直到完成。
		for(auto& it:m_pool) {
	    		auto conn = it;
#if BOOST_VERSION >= 108900
	    		conn->async_run(m_cfg, boost::asio::consign(boost::asio::detached, conn));
#else
	    		conn->async_run(m_cfg, {}, boost::asio::consign(boost::asio::detached, conn));
#endif
		}
	    // 此标志只记录已发起运行，不能据此判断握手成功。
	    m_is_pool_connected = true;
	}

        // 所有连接都借出时，归还路径负责唤醒等待者。
        if (m_pool.empty()) {
		// 有日志上下文时才检查当前线程是否适合阻塞。
		if (dpp) {
			maybe_warn_about_blocking(dpp);
		}
		//wait until m_pool is not empty
		// 等待时释放池锁让归还者入队，醒来重新持锁确认还有连接。
		m_cond_var.wait(lock, [this] { return !m_pool.empty(); });
        }
        // 在解锁前摘掉队首，避免两个请求同时借到它。
        auto conn = m_pool.front();
        m_pool.pop_front();
        return conn;
    }

    // 请求完成或抛出异常后由执行方归还一次。
    void release(std::shared_ptr<connection> conn) {
        // 持锁将连接放回队尾，等待者重获锁后才能取走。
        std::unique_lock<std::mutex> lock(m_aquire_release_mtx);
        m_pool.push_back(conn);
	// Notify one waiting thread that a connection is available
	m_cond_var.notify_one();
    }

    // 在池锁下读取瞬时空闲数，借出项不计入。
    int current_pool_size() const {
        std::unique_lock<std::mutex> lock(m_aquire_release_mtx);
        return m_pool.size();
    }

    // 取消范围限于此刻空闲的连接，不等待在途请求归还。
    void cancel_all() {
        // 遍历期间阻止借还改变队列。
        std::unique_lock<std::mutex> lock(m_aquire_release_mtx);
        // 从未启动的池无需发出取消请求。
        if(m_is_pool_connected) {
	// 逐个通知连接，队列与启动标志保持原状。
	for(auto& conn : m_pool) {
		conn->cancel();
        }
      }
    }

private:
    // 外部事件循环需覆盖连接执行器的使用期。
    boost::asio::io_context* m_ioc;
    // 所有连接启动时使用同一份配置副本。
    boost::redis::config m_cfg;
    // 队首借出、队尾归还的空闲连接队列。
    std::deque<std::shared_ptr<connection>> m_pool;
    // 保护空闲队列和启动标志，不跨 Redis 请求持有。
    mutable std::mutex m_aquire_release_mtx;
    // 每次归还唤醒一个等待空位的借用者。
    std::condition_variable m_cond_var;
    // 初始为假，避免重复调用整池的 async_run。
    bool m_is_pool_connected{false};
};


namespace net = boost::asio;
using boost::redis::config;
using boost::redis::connection;
using boost::redis::request;
using boost::redis::response;
using boost::redis::ignore_t;

// 对象哈希的 HMGET 返回位置依赖下面的字段顺序。
enum class ObjectFields { // Fields stored in object directory 
  // 对象目录名。
  ObjName,
  // 组成对象键的桶标识。
  BucketName,
  // 用字符串保存的时间值。
  CreationTime,
  // 数字化的脏标志。
  Dirty,
  // 合并后的缓存端点串。
  Hosts,
  // 列举时返回的实体标签。
  Etag,
  // 整个对象的字节数。
  ObjSize,
  // 所有者标识所在列。
  UserID,
  // 所有者显示名所在列。
  DisplayName
};

// 块查询的前五列描述块本身，其余列沿用对象字段顺序。
enum class BlockFields { // Fields stored in block directory 
  // 块起始偏移。
  BlockID,
  // 块所属的版本串。
  Version, 
  // 该版本是否为删除标记。
  DeleteMarker,
  // 当前块的字节数。
  Size,
  // LFUDA 的全局权重列。
  GlobalWeight,
  // 定位该块的对象名。
  ObjName,
  // 生成块键时使用的桶标识。
  BucketName,
  // 头记录中的对象时间。
  CreationTime,
  // 当前块是否待写回。
  Dirty,
  // 持有该块的节点列表。
  Hosts,
  // 头记录携带的对象标签。
  Etag,
  // 列举时使用的对象总长度。
  ObjSize,
  // 版本所有者的用户标识。
  UserID,
  // 版本所有者的显示名。
  DisplayName
};

// 对象属性也嵌入块记录，使列举可以从头记录取回展示信息。
struct CacheObj {
  // 写头时可带版本前缀，最新头对前导下划线另做转义。
  std::string objName; /* S3 object name */
  // 写头路径在此传桶实例 ID，同名桶可据此区分。
  std::string bucketName; /* S3 bucket name */
  // 写头路径把修改时间转成浮点秒的字符串。
  std::string creationTime; /* Creation time of the S3 Object */
  // 默认干净，写回缓存接收普通写请求后可置脏。
  bool dirty{false};
  // 内存中按端点去重，写入目录时以下划线连接。
  std::unordered_set<std::string> hostsList; /* List of hostnames <ip:port> of object locations for multiple backends */
  // 列举对象时从头记录取回的 ETag。
  std::string etag; //etag needed for list objects
  // 头记录携带对象的计费字节数。
  uint64_t size; //total object size (and not block size), needed for list objects
  // 列版本时用来标识所有者。
  std::string user_id; // id of user, needed for list object versions
  // 与用户标识一起还原所有者信息。
  std::string display_name; // display name of owner, needed for list object versions
};

// 目录只存块的位置和属性，正文由缓存驱动另存。
struct CacheBlock {
  // 嵌入的脏位和节点集合描述当前块。
  CacheObj cacheObj;
  // 数据块用起始字节偏移，头记录用零偏移和零长度。
  uint64_t blockID;
  // 版本单独存为字段，构造块键时不会自动追加它。
  std::string version;
  // 删除标记也有头记录，不能仅凭头存在认定有正文。
  bool deleteMarker{false};
  // 与偏移共同参与寻址，尾块按实际长度查找。
  uint64_t size; /* Block size in bytes */
  // 全局权重随块写入 Redis，与本机堆中的权重分开。
  int globalWeight = 0; /* LFUDA policy variable */
  /* Blocks use the cacheObj's dirty and hostsList metadata to store their dirty flag values and locations in the block directory. */
};

// 三种目录共用连接池注入接口。
class Directory {
  public:
	// 未注入池时，执行辅助函数使用各目录持有的共享连接。
	std::shared_ptr<RedisPool> redis_pool{nullptr}; // Redis connection pool
        // 驱动可让多个目录复用同一组空闲连接。
    	void set_redis_pool(std::shared_ptr<RedisPool> pool) {
      	redis_pool = pool;
    }
    // 默认构造保留空池指针。
    Directory() {}
};

// 把跨目录的多条命令合为一次请求，不提供事务回滚。
class Pipeline {
  public:
    // 保存执行整批命令所需的连接与可选池。
    Pipeline(std::shared_ptr<connection>& conn, std::shared_ptr<RedisPool> redis_pool) : conn(conn), redis_pool(redis_pool) {}
    // 开始收集命令，这一步没有网络往返。
    void start() { pipeline_mode = true; }
    //executes all commands and sets pipeline mode to false
    // 退出收集模式并等待执行结果，不逐条核实变更数。
    int execute(const DoutPrefixProvider* dpp, optional_yield y);
    // 目录据此选择追加命令或立即发送。
    bool is_pipeline() { return pipeline_mode; }
    // 返回同一个请求供块哈希和两个有序集合依次追加。
    request& get_request() { return req; }

  private:
    // 未使用池时从这条连接发出整批请求。
    std::shared_ptr<connection> conn;
    // 执行时才向池借连接。
    std::shared_ptr<RedisPool> redis_pool{nullptr};
    // 保存调用方追加的命令，执行方法没有显式清空它。
    request req;
    // 默认关闭，调用 start 后才接受延迟执行。
    bool pipeline_mode{false};
};

// 以桶实例 ID 为键维护供缓存列举使用的对象名集合。
class BucketDirectory: public Directory {
  public:
    // 留存共享连接以支持无池调用。
    BucketDirectory(std::shared_ptr<connection>& conn) : conn(conn) {}
    // 返回桶目录键的存在计数或负错误码。
    int exist_key(const DoutPrefixProvider* dpp, const std::string& bucket_id, optional_yield y);
    // 成员分值固定为零，启用管线时只追加对象名。
    int zadd(const DoutPrefixProvider* dpp, const std::string& bucket_id, double score, const std::string& member, optional_yield y, Pipeline* pipeline=nullptr);
    // 删除一个名字，未移除成员时返回缺失。
    int zrem(const DoutPrefixProvider* dpp, const std::string& bucket_id, const std::string& member, optional_yield y);
    // 按字典序取名字，两项分页参数均为零时不限制条数。
    int zrange(const DoutPrefixProvider* dpp, const std::string& bucket_id, const std::string& start, const std::string& stop, uint64_t offset, uint64_t count, std::vector<std::string>& members, optional_yield y);
    // 扫描匹配成员并追加到输出，下一游标按值传入无法回传。
    int zscan(const DoutPrefixProvider* dpp, const std::string& bucket_id, uint64_t cursor, const std::string& pattern, uint64_t count, std::vector<std::string>& members, uint64_t next_cursor, optional_yield y);
    // 通过引用返回成员从零开始的排名。
    int zrank(const DoutPrefixProvider* dpp, const std::string& bucket_id, const std::string& member, uint64_t& rank, optional_yield y);
    // 解除整个桶目录键，不连带删除块。
    int del(const DoutPrefixProvider* dpp, const std::string& bucket_id, optional_yield y);

  private:
    // 保存无池模式下访问桶集合的连接。
    std::shared_ptr<connection> conn;
};

// 对象键既有哈希接口也有版本集合接口，两者要求不同的 Redis 键类型。
class ObjectDirectory: public Directory {
  public:
    // 共享连接随对象目录一起持有。
    ObjectDirectory(std::shared_ptr<connection>& conn) : conn(conn) {}

    // 检查对象键，不区分哈希与有序集合。
    int exist_key(const DoutPrefixProvider* dpp, CacheObj* object, optional_yield y);

    // 用 HSET 写入对象字段，当前签名没有条件写参数。
    int set(const DoutPrefixProvider* dpp, CacheObj* object, optional_yield y); /* If nx is true, set only if key doesn't exist */
    // 以桶和对象名查哈希，成功时回填对象。
    int get(const DoutPrefixProvider* dpp, CacheObj* object, optional_yield y);
    // 复制目录键并改写目标名字，不搬运正文。
    int copy(const DoutPrefixProvider* dpp, CacheObj* object, const std::string& copyName, const std::string& copyBucketName, optional_yield y);
    //Pipelined version of del using boost::redis::generic_response for del bucket
    // 批量解除对象键，不逐项返回删除数。
    int del(const DoutPrefixProvider* dpp, std::vector<CacheObj>& objects, optional_yield y);
    // 单键删除会检查是否实际移除了键。
    int del(const DoutPrefixProvider* dpp, CacheObj* object, optional_yield y);
    // 更新单列时可能把拼接或规范化后的值写回实参。
    int update_field(const DoutPrefixProvider* dpp, CacheObj* object, const std::string& field, std::string& value, optional_yield y);
    // 将版本串按分值放入对象集合，可与头写入合并发送。
    int zadd(const DoutPrefixProvider* dpp, CacheObj* object, double score, const std::string& member, optional_yield y, Pipeline* pipeline=nullptr);
    // 按升序排名取版本，空范围报缺失。
    int zrange(const DoutPrefixProvider* dpp, CacheObj* object, int start, int stop, std::vector<std::string>& members, optional_yield y);
    // 按降序排名取版本，允许成功返回空数组。
    int zrevrange(const DoutPrefixProvider* dpp, CacheObj* object, const std::string& start, const std::string& stop, std::vector<std::string>& members, optional_yield y);
    // 按版本成员精确移除一项。
    int zrem(const DoutPrefixProvider* dpp, CacheObj* object, const std::string& member, optional_yield y);
    // 清理线程可按时间分值区间移除多个版本。
    int zremrangebyscore(const DoutPrefixProvider* dpp, CacheObj* object, double min, double max, optional_yield y);
    // 通过字符串输出升序排名。
    int zrank(const DoutPrefixProvider* dpp, CacheObj* object, const std::string& member, std::string& index, optional_yield y);
    //Return value is the incremented value, else return error
    // 在独立计数键上递增版本序号。
    int incr(const DoutPrefixProvider* dpp, CacheObj* object, optional_yield y);

  private:
    // 对象命令在无池时共用此连接。
    std::shared_ptr<connection> conn;

    // 桶标识和目录对象名共同决定对象键。
    std::string build_index(CacheObj* object);
};

// 按对象、偏移和长度定位缓存块及零长度头记录。
class BlockDirectory: public Directory {
  public:
    // 保存批量读取也会用到的共享连接。
    BlockDirectory(std::shared_ptr<connection>& conn) : conn(conn) {}
    
    // 只检查目录键，不探测节点上的数据。
    int exist_key(const DoutPrefixProvider* dpp, CacheBlock* block, optional_yield y);

    //Pipelined version of set
    // 先编码所有块再一次提交多条哈希写。
    int set(const DoutPrefixProvider* dpp, std::vector<CacheBlock>& blocks, optional_yield y);
    // 单块可以立即写，也可以随外部管线提交。
    int set(const DoutPrefixProvider* dpp, CacheBlock* block, optional_yield y, Pipeline* pipeline=nullptr);
    // 使用输入块的定位字段查回整条元数据。
    int get(const DoutPrefixProvider* dpp, CacheBlock* block, optional_yield y);
    //Pipelined version of get using boost::redis::response for list bucket
    // 固定响应槽数须覆盖输入块数，空槽保留原块。
    template <size_t N = 100>
    int get(const DoutPrefixProvider* dpp, std::vector<CacheBlock>& blocks, optional_yield y);
    //Pipelined version of get using boost::redis::generic_response
    // 动态批量读取按返回的字段名拆解哈希。
    int get(const DoutPrefixProvider* dpp, std::vector<CacheBlock>& blocks, optional_yield y);
    // 目标使用零偏移零长度的头键。
    int copy(const DoutPrefixProvider* dpp, CacheBlock* block, const std::string& copyName, const std::string& copyBucketName, optional_yield y);
    //Pipelined version of del using boost::redis::generic_response for del bucket
    // 批量移除目录键，不核对各块是否原先存在。
    int del(const DoutPrefixProvider* dpp, std::vector<CacheBlock>& blocks, optional_yield y);
    // 单块不存在时报告缺失。
    int del(const DoutPrefixProvider* dpp, CacheBlock* block, optional_yield y);
    // 节点列执行追加，其他列按字段规则覆盖。
    int update_field(const DoutPrefixProvider* dpp, CacheBlock* block, const std::string& field, std::string& value, optional_yield y);
    // 移除最后一个节点时连同块目录键一起删除。
    int remove_host(const DoutPrefixProvider* dpp, CacheBlock* block, std::string& value, optional_yield y);
    // 用块键访问有序集合时要求该键可用作集合。
    int zadd(const DoutPrefixProvider* dpp, CacheBlock* block, double score, const std::string& member, optional_yield y);
    // 读取升序排名区间，空结果返回参数错误。
    int zrange(const DoutPrefixProvider* dpp, CacheBlock* block, int start, int stop, std::vector<std::string>& members, optional_yield y);
    // 读取倒序排名区间，零代表最高分位置。
    int zrevrange(const DoutPrefixProvider* dpp, CacheBlock* block, int start, int stop, std::vector<std::string>& members, optional_yield y);
    // 要求确实移除一个成员才成功。
    int zrem(const DoutPrefixProvider* dpp, CacheBlock* block, const std::string& member, optional_yield y);

  private:
    // 动态批量读取直接使用这条连接。
    std::shared_ptr<connection> conn;
    // 块版本若要参与键名，须由调用方编码进对象名。
    std::string build_index(CacheBlock* block);

    // 按字段名和值交替追加，供两种写入容器复用。
    template<SeqContainer Container>
    int set_values(const DoutPrefixProvider* dpp, CacheBlock& block, Container& redisValues, optional_yield y);
};

} } // namespace rgw::d4n
