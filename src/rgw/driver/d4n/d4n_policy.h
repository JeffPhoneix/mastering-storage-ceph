#pragma once

#include <boost/asio/awaitable.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/heap/fibonacci_heap.hpp>
#include <boost/system/detail/errc.hpp>

#include "d4n_directory.h"
#include "rgw_sal_d4n.h"
#include "rgw_cache_driver.h"

namespace rgw { namespace d4n {

namespace asio = boost::asio;
namespace sys = boost::system;

// 未从缓存恢复时，引用参数默认指向本编译单元的空串。
static std::string empty = std::string();

// 引用操作与访问权重分开传递，供已有块增减使用计数。
enum RefCount {
  // 不改变已有引用数。
  NOOP = 0,
  // 读者取得块时增加引用。
  INCR = 1,
  // 使用结束后释放一次引用。
  DECR = 2,
};

// 脏对象在清理队列中的状态决定删除请求能否阻止写回。
enum class State { // state machine for dirty objects in the cache
  // 尚未开始写回，可以改为失效。
  INIT,
  // 清理已接手，失效请求需要等该键离队。
  IN_PROGRESS, // object is being written to the backend
  // 清理时只删缓存，不提交后台写入。
  INVALID // object is to be deleted during cleanup 
};

// 统一缓存块替换与脏对象管理接口，具体能力取决于策略。
class CachePolicy {
  protected:
    // 块条目嵌入链表钩子，LRU 可直接将条目挂入队列。
    struct Entry : public boost::intrusive::list_base_hook<> {
      // 缓存驱动的完整键，头键不含偏移和长度后缀。
      std::string key;
      // 调用方提供的起始字节偏移，清理更新时可传零。
      uint64_t offset;
      // 当前记录的字节长度，头条目使用零。
      uint64_t len;
      // 关联对象的版本，用于区分覆盖写。
      std::string version;
      // LFUDA 拒绝淘汰仍需写回的块。
      bool dirty;
      // 初始无引用，正值会阻止 LFUDA 选中该块。
      uint64_t refcount{0};
      // 默认构造未填写位置和脏位，使用前须由调用方设置。
      Entry() = default;
      // 一次保存块位置、版本和初始使用状态。
      Entry(const std::string& key, uint64_t offset, uint64_t len, const std::string& version, bool dirty, uint64_t refcount) : key(key), offset(offset), 
											        len(len), version(version), dirty(dirty), refcount(refcount) {}
      };
   
    //The disposer object function
    // 侵入式链表摘链后需要另行释放条目内存。
    struct Entry_delete_disposer {
      // 只销毁策略节点，不删除缓存文件。
      void operator()(Entry* e) {
        delete e;
      }
    };

    // 保存请求结束后后台仍需使用的对象级写回信息。
    struct ObjEntry {
      // 头缓存键，同时作为拼接各数据块键的前缀。
      std::string key;
      // 清理时与最新头的版本比较，避免误改新版本。
      std::string version;
      // 为真时清理走后端删除操作，跳过正文写入。
      bool delete_marker;
      // 对象字节数，决定分块遍历终点。
      uint64_t size;
      // 以秒计的排序时间，失效对象忙时可被推迟。
      double creationTime;
      // 下层加载用户及确定租户所用的身份。
      rgw_user user;
      // 提交下层完整写入时带回原实体标签。
      std::string etag;
      // 与租户及桶实例 ID 共同定位后端桶。
      std::string bucket_name;
      // 选择桶实例，也用于清理 Redis 桶目录。
      std::string bucket_id;
      // 保留对象名及实例信息以重建下层 SAL 对象。
      rgw_obj_key obj_key;
      // 默认构造不提供有效的大小、时间或删除标志。
      ObjEntry() = default;
      // 按值保存写回快照，后台无需引用原请求的对象。
      ObjEntry(const std::string& key, const std::string& version, bool delete_marker, uint64_t size,
		double creationTime, const rgw_user& user, const std::string& etag,
		const std::string& bucket_name, const std::string& bucket_id, const rgw_obj_key& obj_key) : key(key), version(version), delete_marker(delete_marker), size(size),
									      creationTime(creationTime), user(user), etag(etag), 
									      bucket_name(bucket_name), bucket_id(bucket_id), obj_key(obj_key) {}
    };

  public:
    // 策略专用资源由派生类建立。
    CachePolicy() {}
    // 允许策略驱动经基类指针销毁实际策略。
    virtual ~CachePolicy() = default; 

    // 传入下一层存储驱动，供需要写回的实现使用。
    virtual int init(CephContext* cct, const DoutPrefixProvider* dpp, asio::io_context& io_context, rgw::sal::Driver* _driver) = 0;
    // 只查本机策略表是否有键。
    virtual int exist_key(const std::string& key) = 0;
    // 按请求的空间阈值尝试淘汰，成功不预留空间。
    virtual int eviction(const DoutPrefixProvider* dpp, uint64_t size, optional_yield y) = 0;
    // 对已有键尝试调整引用，未命中或不支持时返回假。
    virtual bool update_refcount_if_key_exists(const DoutPrefixProvider* dpp, const std::string& key, uint8_t op, optional_yield y) = 0;
    // 登记块访问，脏位可省略，恢复串可携带保存的权重。
    virtual void update(const DoutPrefixProvider* dpp, const std::string& key, uint64_t offset, uint64_t len, const std::string& version, std::optional<bool> dirty, uint8_t op, optional_yield y, std::string& restore_val=empty) = 0;
    // 按头键登记后续要写回或清除的对象快照。
    virtual void update_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, const std::string& version, bool deleteMarker, uint64_t size, 
			    double creationTime, const rgw_user& user, const std::string& etag, const std::string& bucket_name, const std::string& bucket_id,
			    const rgw_obj_key& obj_key, uint8_t op, optional_yield y, std::string& restore_val=empty) = 0;
    // 移除块策略记录，缓存内容须另行删除。
    virtual bool erase(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y) = 0;
    // 移除对象级跟踪项，不表示后端写入成功。
    virtual bool erase_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y) = 0;
    // 尝试将待写回对象转为只清除缓存的状态。
    virtual bool invalidate_dirty_object(const DoutPrefixProvider* dpp, const std::string& key) = 0;
    // 由支持写回的策略提供后台消费入口。
    virtual void cleaning(const DoutPrefixProvider* dpp) = 0;
};

// LFUDA 分开维护块淘汰顺序和对象写回顺序。
class LFUDAPolicy : public CachePolicy {
  private:
    // 比较器决定堆顶候选，真正淘汰前仍要检查引用与脏位。
    template<typename T>
    struct EntryComparator {
      // 返回真表示第一个条目在堆中优先级较低。
      bool operator()(T* const e1, T* const e2) const {
        // order the min heap using localWeight, refcount and dirty flag so that dirty blocks and blocks with positive refcount are at the bottom
        // 脏位相同或双方都有引用时只比权重，小权重优先。
        if ((e1->dirty && e2->dirty) || (!e1->dirty && !e2->dirty) || (e1->refcount > 0 && e2->refcount > 0)) {
	        return e1->localWeight > e2->localWeight;
        // 剩余情况下脏块排在干净块之后。
        } else if (e1->dirty && !e2->dirty){
          return true;
        // 反向比较时保留干净块的优先级。
        } else if (!e1->dirty && e2->dirty) {
          return false;
        // 前面已覆盖全部脏位组合，后续引用分支不能单独保证无引用者优先。
        } else if (e1->refcount > 0 && e2->refcount == 0) {
          return true;
        } else if (e1->refcount == 0 && e2->refcount > 0) {
          return false;
        }else {
          return e1->localWeight > e2->localWeight;
        }
      }
    }; 

    // 对象堆按时间选取下一次清理目标。
    template<typename T>
    struct ObjectComparator {
      // 较晚的时间排后，同一时间没有额外排序条件。
      bool operator()(T* const e1, T* const e2) const {
        // order the min heap using creationTime
        return e1->creationTime > e2->creationTime;
      }
    };

    // 在通用块信息上附加 LFUDA 排序权重和堆位置。
    struct LFUDAEntry : public Entry {
      // 正常命中累加当前年龄，清脏时可保留原权重。
      int localWeight;
      // 句柄类型必须与块堆的比较器一致。
      using handle_type = boost::heap::fibonacci_heap<LFUDAEntry*, boost::heap::compare<EntryComparator<LFUDAEntry>>>::handle_type;
      // 通过句柄直接调整或删除该节点。
      handle_type handle;
      // 默认构造尚未绑定堆位置。
      LFUDAEntry() = default;
      // 新块可从当前年龄或恢复出的权重开始排序。
      LFUDAEntry(const std::string& key, uint64_t offset, uint64_t len, const std::string& version, bool dirty, uint64_t refcount, int localWeight) : Entry(key, offset, len, version, dirty, refcount), 
														       localWeight(localWeight) {}
      
      // 入堆后保存返回的可更新句柄。
      void set_handle(handle_type handle_) { handle = handle_; }
    };

    // 脏对象节点保存可在延期时重新排序的堆句柄。
    struct LFUDAObjEntry : public ObjEntry {
      // 对象句柄指向按创建时间组织的堆。
      using handle_type = boost::heap::fibonacci_heap<LFUDAObjEntry*, boost::heap::compare<ObjectComparator<LFUDAObjEntry>>>::handle_type;
      // 失效对象有引用时通过该位置推迟清理。
      handle_type handle;

      // 复制完整对象上下文，状态另存于对象表。
      LFUDAObjEntry(const std::string& key, const std::string& version, bool deleteMarker, uint64_t size,
                     double creationTime, const rgw_user& user, const std::string& etag,
                     const std::string& bucket_name, const std::string& bucket_id, const rgw_obj_key& obj_key) : ObjEntry(key, version, deleteMarker, size,
									    creationTime, user, etag, bucket_name, bucket_id, obj_key) {}

      // 记录入堆位置供清理和移除路径使用。
      void set_handle(handle_type handle_) { handle = handle_; }
    };

    // 块堆只保存指针，与块表共享条目。
    using Heap = boost::heap::fibonacci_heap<LFUDAEntry*, boost::heap::compare<EntryComparator<LFUDAEntry>>>;
    // 对象堆独立按时间排序，不使用访问权重。
    using Object_Heap = boost::heap::fibonacci_heap<LFUDAObjEntry*, boost::heap::compare<ObjectComparator<LFUDAObjEntry>>>;
    // 淘汰只检查此堆的堆顶。
    Heap entries_heap;
    // 清理线程每轮从最早的对象开始。
    Object_Heap object_heap; //This heap contains dirty objects ordered by their creation time, used for cleaning method
    // 用缓存键定位块节点，更新时无需遍历堆。
    std::unordered_map<std::string, LFUDAEntry*> entries_map;
    // 头键同时定位对象节点和可变清理状态。
    std::unordered_map<std::string, std::pair<LFUDAObjEntry*, State> > o_entries_map; //Contains only dirty objects, used for look-up
    // 块更新与淘汰用此锁保护块表、堆及待写权重。
    std::mutex lfuda_lock;
    // 串行化对象堆、对象表和失效状态的变更。
    std::mutex lfuda_cleaning_lock;
    // 新脏对象入队或退出时唤醒空队列等待者。
    std::condition_variable cond;
    // 对象移出表后通知等待写回结束的失效请求。
    std::condition_variable state_cond;
    // 权重积累到阈值或退出时唤醒写属性线程。
    std::condition_variable lw_cond;
    // 同类实例共享清理线程退出标志。
    inline static std::atomic<bool> quit{false};
    // 权重写线程可独立于对象清理停止。
    inline static std::atomic<bool> lw_quit{false};

    // 年龄从一开始，权重累计值与比较基线用于周期同步。
    int age = 1, weightSum = 0, postedSum = 0;
    // 保存可选等待上下文，未提供时调用可阻塞当前线程。
    optional_yield y = null_yield;
    // 策略同步与内部目录复用驱动传入的 Redis 连接。
    std::shared_ptr<connection> conn;
    // 清除块脏位和淘汰节点时访问块哈希。
    BlockDirectory* blockDir;
    // 写回后按时间分值清理版本成员。
    ObjectDirectory* objDir;
    // 最新版本写回后可从缓存桶集合撤下名字。
    BucketDirectory* bucketDir;
    // 借用缓存驱动读取正文和更新扩展属性。
    rgw::cache::CacheDriver* cacheDriver;
    // 同步协程启动后才有定时器可取消。
    std::optional<asio::steady_timer> rthread_timer;
    // 指向 D4N 下方的 SAL 驱动，写回不再经过本层缓存。
    rgw::sal::Driver* driver;
    // 只在开启写缓存时启动对象清理线程。
    std::thread tc;
    // 后台批量写本地权重属性的线程。
    std::thread lwthread;
    //data structure for accumulating updated blocks
    // 每个键在当前批次只保留首次插入的权重。
    std::unordered_map<std::string, uint64_t> updated_blocks;
    // 按不同键的数量触发提前写出。
    static constexpr size_t LOCALWEIGHT_BATCH_SIZE = 10000;

    // 持块锁检查堆顶，成功时调用者接管候选描述。
    CacheBlock* get_victim_block(const DoutPrefixProvider* dpp, optional_yield y);
    // 在本地年龄与 Redis 年龄之间同步较大值。
    int age_sync(const DoutPrefixProvider* dpp, optional_yield y); 
    // 比较权重均值并发布节点统计。
    int local_weight_sync(const DoutPrefixProvider* dpp, optional_yield y); 
    // 在事件循环上周期更新年龄和权重。
    asio::awaitable<void> redis_sync(const DoutPrefixProvider* dpp, optional_yield y);
    // 请求取消定时等待，不等待分离协程退出。
    void rthread_stop() {
      // 停止方取得块锁，协程本身没有用这把锁包围整个等待周期。
      std::lock_guard l{lfuda_lock};

      // 协程尚未创建定时器时跳过取消。
      if (rthread_timer) {
	// 进行中的等待可收到操作取消错误。
	rthread_timer->cancel();
      }
    }
    // 调用方持块锁查找，返回的裸指针不延长条目寿命。
    LFUDAEntry* find_entry(const std::string& key) {
      auto it = entries_map.find(key); 
      // 未登记的键交由调用方选择新建或返回未命中。
      if (it == entries_map.end())
        return nullptr;
      return it->second;
    }
    // 逐块删除失效对象，遇到在用块返回忙供延期。
    int delete_data_blocks(const DoutPrefixProvider* dpp, LFUDAObjEntry* e, optional_yield y);

  public:
    // 保存借用的缓存驱动并为策略单独建立三个目录。
    LFUDAPolicy(std::shared_ptr<connection>& conn, rgw::cache::CacheDriver* cacheDriver, optional_yield y) : CachePolicy(), 
                                                                                                             y(y),
													     conn(conn), 
													     cacheDriver(cacheDriver)
    {
      // 三个目录共用连接，本构造过程未注入连接池。
      blockDir = new BlockDirectory{conn};
      objDir = new ObjectDirectory{conn};
      bucketDir = new BucketDirectory{conn};
    }
    // 依次请求停止同步、释放目录并回收工作线程和条目。
    ~LFUDAPolicy() {
      // 取消定时等待不会同步等待协程结束。
      rthread_stop();
      // 目录在清理线程合并前就释放，仍在使用目录的路径需留意寿命。
      delete bucketDir;
      delete blockDir;
      delete objDir;
      // 分别置位让两个工作循环退出。
      quit = true;
      lw_quit = true;
      // 唤醒等待对象和等待权重批次的线程。
      cond.notify_all();
      lw_cond.notify_all();
      // 只等待已启动且仍可合并的线程。
      if (tc.joinable()) { tc.join(); }
      if (lwthread.joinable()) { lwthread.join(); }
      // 以块表为准释放仍在堆中的块节点。
      for (auto& it : entries_map) {
        delete it.second;
      }
      // 对象表的二元组中只有首项指向需要释放的节点。
      for (auto& it : o_entries_map) {
        delete it.second.first;
      }
    }

    // 恢复缓存条目，再启动后台任务和 Redis 同步。
    virtual int init(CephContext *cct, const DoutPrefixProvider* dpp, asio::io_context& io_context, rgw::sal::Driver *_driver);
    // 在块锁下报告本地策略命中。
    virtual int exist_key(const std::string& key) override;
    // 尝试释放足够空间，堆顶不可用时返回空间不足。
    virtual int eviction(const DoutPrefixProvider* dpp, uint64_t size, optional_yield y) override;
    // 在一次持锁期间完成查找和引用变更。
    virtual bool update_refcount_if_key_exists(const DoutPrefixProvider* dpp, const std::string& key, uint8_t op, optional_yield y) override;
    // 更新块堆并按需积累待写出的权重。
    virtual void update(const DoutPrefixProvider* dpp, const std::string& key, uint64_t offset, uint64_t len, const std::string& version, std::optional<bool> dirty, uint8_t op, optional_yield y, std::string& restore_val=empty) override;
    // 为外部调用者加锁删除块记录。
    virtual bool erase(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y) override;
    // 已持块锁的路径直接调用，避免重复加锁。
    virtual bool _erase(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y);
    // 将对象按时间入堆，恢复标志可使其直接进入失效状态。
    virtual void update_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, const std::string& version, bool deleteMarker, uint64_t size, 
			    double creationTime, const rgw_user& user, const std::string& etag, const std::string& bucket_name, const std::string& bucket_id,
			    const rgw_obj_key& obj_key, uint8_t op, optional_yield y, std::string& restore_val=empty) override;
    // 删除对象节点后通知等待该键离队的线程。
    virtual bool erase_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y) override;
    // 已在写回时等待键消失并返回假。
    virtual bool invalidate_dirty_object(const DoutPrefixProvider* dpp, const std::string& key) override;
    // 按时间处理失效删除和普通写回两种任务。
    virtual void cleaning(const DoutPrefixProvider* dpp) override;
    // 查询对象节点时由调用方协调对象表的并发访问。
    LFUDAObjEntry* find_obj_entry(const std::string& key) {
      auto it = o_entries_map.find(key);
      // 未命中时没有可借用的对象指针。
      if (it == o_entries_map.end()) {
        return nullptr;
      }
      return it->second.first;
    }
    // 替换后续策略调用使用的等待上下文。
    void save_y(optional_yield y) { this->y = y; }
    // 达到批量阈值或超时后写缓存权重属性。
    void localweight_writer(const DoutPrefixProvider* dpp);
};

// LRU 按最近使用顺序替换块，未实现后台写回。
class LRUPolicy : public CachePolicy {
  private:
    // 链表节点直接嵌入 Entry，摘链与释放须配对。
    typedef boost::intrusive::list<Entry> List;

    // 键到链表节点的映射供更新时定位旧项。
    std::unordered_map<std::string, Entry*> entries_map;
    // 单独登记脏对象，没有对应的时间堆。
    std::unordered_map<std::string, ObjEntry*> o_entries_map;
    // 同一把锁保护两张表和最近使用链表。
    std::mutex lru_lock;
    // 表头最久未更新，表尾最近使用。
    List entries_lru_list;
    // 通过外部缓存驱动查空间并移除内容。
    rgw::cache::CacheDriver* cacheDriver;

    // 已持 LRU 锁时使用的内部摘链入口。
    bool _erase(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y);

  public:
    // 只借用缓存驱动，不建立 Redis 目录。
    LRUPolicy(rgw::cache::CacheDriver* cacheDriver) : cacheDriver{cacheDriver} {}

    // 初始化直接成功，不创建后台任务。
    virtual int init(CephContext* cct, const DoutPrefixProvider* dpp, asio::io_context& io_context, rgw::sal::Driver* _driver) { return 0; }
    // 返回块表中的存在标志。
    virtual int exist_key(const std::string& key) override;
    // 按链表头部顺序淘汰直到满足空间要求。
    virtual int eviction(const DoutPrefixProvider* dpp, uint64_t size, optional_yield y) override;
    // 此实现不调整引用，调用始终返回假。
    virtual bool update_refcount_if_key_exists(const DoutPrefixProvider* dpp, const std::string& key, uint8_t op, optional_yield y) override { return false; }
    // 通过重建条目把访问过的键移至表尾。
    virtual void update(const DoutPrefixProvider* dpp, const std::string& key, uint64_t offset, uint64_t len, const std::string& version, std::optional<bool> dirty, uint8_t op, optional_yield y, std::string& restore_val=empty) override;
    // 保存对象快照，不触发异步写回。
    virtual void update_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, const std::string& version, bool deleteMarker, uint64_t size, 
			    double creationTime, const rgw_user& user, const std::string& etag, const std::string& bucket_name, const std::string& bucket_id,
    			    const rgw_obj_key& obj_key, uint8_t op, optional_yield y, std::string& restore_val=empty) override;
    // 持锁移除块映射与链表节点。
    virtual bool erase(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y) override;
    // 只移除脏对象表中的映射。
    virtual bool erase_dirty_object(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y) override;
    // 没有失效状态机，始终报告未标记。
    virtual bool invalidate_dirty_object(const DoutPrefixProvider* dpp, const std::string& key) override { return false; }
    // 空实现不会消费脏对象表。
    virtual void cleaning(const DoutPrefixProvider* dpp) override {}
};

// 按策略名构造实现并持有其生命周期。
class PolicyDriver {
  private:
    // 保留构造时传入的策略选择。
    std::string policyName;
    // 仅两个已识别分支会初始化这个拥有所有权的指针。
    CachePolicy* cachePolicy;

  public:
    // 调用方需传入已支持的名字，没有默认回退策略。
    PolicyDriver(std::shared_ptr<connection>& conn, rgw::cache::CacheDriver* cacheDriver, const std::string& _policyName, optional_yield y) : policyName(_policyName) 
    {
      // 当前 D4N 驱动初始化时传入此名称。
      if (policyName == "lfuda") {
	cachePolicy = new LFUDAPolicy(conn, cacheDriver, y);
      // LRU 分支只需本机缓存驱动。
      } else if (policyName == "lru") {
	cachePolicy = new LRUPolicy(cacheDriver);
      }
    }
    // 经虚析构释放所选策略及其自管资源。
    ~PolicyDriver() {
      delete cachePolicy;
    }

    // 返回借用指针，调用者不得超过驱动寿命使用。
    CachePolicy* get_cache_policy() { return cachePolicy; }
    // 按值返回所选名称。
    std::string get_policy_name() { return policyName; }
};

} } // namespace rgw::d4n
