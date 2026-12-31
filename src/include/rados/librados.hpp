#ifndef __LIBRADOS_HPP
#define __LIBRADOS_HPP

#include <string>
#include <list>
#include <map>
#include <memory>
#include <set>
#include <vector>
#include <utility>
#include "buffer.h"

#include "librados.h"
#include "librados_fwd.hpp"
#include "rados_types.hpp"

#include "cls_traits.hpp"

namespace libradosstriper
{
  class RadosStriper;
}

namespace neorados { class RADOS; }

namespace librados {

// 请求载荷与读回结果共用分段缓冲区类型。
using ceph::bufferlist;

// 对象请求的完成状态、结果和回调由这一实现保存。
struct AioCompletionImpl;
// 池上下文实现持有定位参数及异步写队列。
struct IoCtxImpl;
// 枚举条目在内部保存对象名、命名空间和定位键。
struct ListObjectImpl;
// 迭代器实现负责在当前批次耗尽后继续取对象。
class NObjectIteratorImpl;
// 列表上下文记录跨批次的扫描位置。
struct ObjListCtx;
// 复合操作实现暂存有序动作和写入时间。
class ObjectOperationImpl;
struct PlacementGroupImpl;
// 池管理请求使用独立于对象读写的完成状态。
struct PoolAsyncCompletionImpl;

// 沿用 C 接口的集群容量单位和字段布局。
typedef struct rados_cluster_stat_t cluster_stat_t;
// 池级统计沿用 C 接口的对象数及空间计量方式。
typedef struct rados_pool_stat_t pool_stat_t;

// 旧列表句柄只表示枚举状态，不可作为对象游标比较。
typedef void *list_ctx_t;
// 旧池所有者编号保留在兼容签名中。
typedef uint64_t auid_t;
// 配置环境可在初始化其他客户端时复用。
typedef void *config_t;

// 列举锁持有者时，每条记录对应一组持有身份和凭据。
typedef struct {
  // 强制解锁时用客户端标识指定持有方。
  std::string client;
  // 同一客户端用凭据区分不同的持锁记录。
  std::string cookie;
  // 地址标明持锁客户端的连接端点。
  std::string address;
} locker_t;

// 按池名索引批量取回的统计信息。
typedef std::map<std::string, pool_stat_t> stats_map;

// 回调收到的是内部完成句柄，不能直接当作外层 C++ 包装对象。
typedef void *completion_t;
// 通过注册参数找回业务上下文，其生命周期须覆盖回调执行。
typedef void (*callback_t)(completion_t cb, void *arg);

inline namespace v14_2_0 {

  // 对象操作从该句柄取得池级路由和快照选择。
  class IoCtx;
  // 同一连接下的上下文共享客户端及其请求调度器。
  class RadosClient;

  // 迭代器将当前对象的三项定位信息封装成可复制的条目。
  class CEPH_RADOS_API ListObject
  {
  public:
    // 读取所属命名空间，跨命名空间枚举时用于还原访问范围。
    const std::string& get_nspace() const;
    // 借用条目内的对象名，跨迭代步使用时需保存副本。
    const std::string& get_oid() const;
    // 取回参与对象散列的定位键，空键表示按默认方式定位。
    const std::string& get_locator() const;

    // 默认条目尚未关联实际枚举结果。
    ListObject();
    // 销毁条目时释放持有的内部数据。
    ~ListObject();
    // 复制条目可在迭代器前进后继续使用原结果。
    ListObject( const ListObject&);
    // 用来源条目的内容替换当前记录。
    ListObject& operator=(const ListObject& rhs);
  private:
    // 由迭代器把内部枚举结果交给条目管理。
    ListObject(ListObjectImpl *impl);

    friend class librados::NObjectIteratorImpl;
    friend std::ostream& operator<<(std::ostream& out, const ListObject& lop);

    // 字符串访问器返回的引用依赖此实现存活。
    ListObjectImpl *impl;
  };
  CEPH_RADOS_API std::ostream& operator<<(std::ostream& out, const librados::ListObject& lop);

  // 前向迭代器负责逐项消费池枚举结果。
  class CEPH_RADOS_API NObjectIterator;

  // 游标保存对象顺序中的位置，可用于分段枚举和断点续读。
  class CEPH_RADOS_API ObjectCursor
  {
    public:
    // 为默认位置分配独立的内部对象。
    ObjectCursor();
    // 复制位置后两个游标可分别推进。
    ObjectCursor(const ObjectCursor &rhs);
    // 从非空 C 游标复制位置，原游标仍由原持有者管理。
    explicit ObjectCursor(rados_object_list_cursor c);
    // 析构时释放所持有的位置对象。
    ~ObjectCursor();
    // 复制右侧的扫描位置供后续比较或续读。
    ObjectCursor& operator=(const ObjectCursor& rhs);
    // 比较对象遍历次序以划分区间。
    bool operator<(const ObjectCursor &rhs) const;
    // 相等表示指向相同位置，与游标分配地址无关。
    bool operator==(const ObjectCursor &rhs) const;
    // 释放旧位置并接管传入的 C 游标，调用方不能再单独释放它。
    void set(rados_object_list_cursor c);

    friend class IoCtx;
    friend class librados::NObjectIteratorImpl;
    friend std::ostream& operator<<(std::ostream& os, const librados::ObjectCursor& oc);

    // 将进度序列化为可保存的文本。
    std::string to_str() const;
    // 解析失败时不能按该文本恢复扫描。
    bool from_str(const std::string& s);

    protected:
    // 内部保存由游标管理的对象排序键。
    rados_object_list_cursor c_cursor;
  };
  CEPH_RADOS_API std::ostream& operator<<(std::ostream& os, const librados::ObjectCursor& oc);

  // 按需拉取下一批条目，取数错误可在推进时抛出。
  class CEPH_RADOS_API NObjectIterator {
  public:
    // 声明前向遍历能力，无法按下标随机定位。
    using iterator_category = std::forward_iterator_tag;
    // 每个元素包含一组完整的对象定位信息。
    using value_type = ListObject;
    // 用有符号类型表示迭代距离。
    using difference_type = std::ptrdiff_t;
    // 指针类型描述当前条目，实际访问接口只读。
    using pointer = ListObject*;
    // 引用类型供标准迭代器特征查询。
    using reference = ListObject&;
    // 统一的结束哨兵供各个池的迭代终止判断使用。
    static const NObjectIterator __EndObjectIterator;
    // 默认构造时没有可解引用的枚举实现。
    NObjectIterator(): impl(NULL) {}
    // 销毁迭代器时释放关联的枚举状态。
    ~NObjectIterator();
    // 复制当前迭代状态，空实现也会保留为空。
    NObjectIterator(const NObjectIterator &rhs);
    // 赋入空迭代器时清掉原枚举实现。
    NObjectIterator& operator=(const NObjectIterator& rhs);

    // 两端都有实现时比较枚举状态，否则比较是否同为空。
    bool operator==(const NObjectIterator& rhs) const;
    // 每轮取值前检查是否已到结束位置。
    bool operator!=(const NObjectIterator& rhs) const;
    // 借用当前条目，推进之前应复制需保留的信息。
    const ListObject& operator*() const;
    // 通过只读指针直接访问当前条目的定位字段。
    const ListObject* operator->() const;
    // 先推进并返回自身，取下一项失败可抛出异常。
    NObjectIterator &operator++(); //< Preincrement; errors are thrown as exceptions
    // 保存原位置再推进，返回推进前的副本。
    NObjectIterator operator++(int); //< Postincrement; errors are thrown as exceptions
    friend class IoCtx;
    friend class librados::NObjectIteratorImpl;

    /// get current hash position of the iterator, rounded to the current pg
    // 以 PG 散列位置报告扫描进度，单位并非对象个数。
    uint32_t get_pg_hash_position() const;

    /// move the iterator to a given hash position. this may (will!) be rounded
    /// to the nearest pg. errors are thrown as exceptions
    // 按散列位置重新定位，返回实际落点。
    uint32_t seek(uint32_t pos);

    /// move the iterator to a given cursor position. errors are thrown as exceptions
    // 根据保存的游标恢复到相应的枚举位置。
    uint32_t seek(const ObjectCursor& cursor);

    /// get current cursor position
    // 提取当前位置供后续恢复枚举。
    ObjectCursor get_cursor();

    /**
     * Configure PGLS filter to be applied OSD-side (requires caller
     * to know/understand the format expected by the OSD)
     */
    // 将编码过滤条件交给枚举请求，减少不匹配的结果。
    void set_filter(const bufferlist &bl);

  private:
    // 用池上下文创建的列表状态初始化迭代器。
    NObjectIterator(ObjListCtx *ctx_);
    // 消费下一条记录，必要时继续向集群取数。
    void get_next();
    // 内部状态承载当前条目和后续扫描进度。
    NObjectIteratorImpl *impl;
  };

  // 批量枚举直接返回拥有各字段副本的条目。
  class CEPH_RADOS_API ObjectItem
  {
    public:
    // 对象名仅在相应池和命名空间内解释。
    std::string oid;
    // 记录条目的实际命名空间，便于跨范围扫描后重新访问。
    std::string nspace;
    // 定位键影响该对象映射到哪个 PG。
    std::string locator;
  };

  /// DEPRECATED; do not use
  // 旧监听接口通过虚函数接收通知载荷。
  class CEPH_RADOS_API WatchCtx {
  public:
    // 派生监听对象销毁前应先排空尚未退出的回调。
    virtual ~WatchCtx();
    // 旧回调接收操作码、版本和载荷，缺少独立的错误通知。
    virtual void notify(uint8_t opcode, uint64_t ver, bufferlist& bl) = 0;
  };

  // 新接口区分收到通知和监听会话失效。
  class CEPH_RADOS_API WatchCtx2 {
  public:
    // 调用方负责让监听对象活到注销及回调排空之后。
    virtual ~WatchCtx2();
    /**
     * Callback activated when we receive a notify event.
     *
     * @param notify_id unique id for this notify event
     * @param cookie the watcher we are notifying
     * @param notifier_id the unique client id of the notifier
     * @param bl opaque notify payload (from the notifier)
     */
    // 使用 notify_id 和 cookie 确认本次通知，notifier_id 标识发送方。
    virtual void handle_notify(uint64_t notify_id,
			       uint64_t cookie,
			       uint64_t notifier_id,
			       bufferlist& bl) = 0;

    /**
     * Callback activated when we encounter an error with the watch.
     *
     * Errors we may see:
     *   -ENOTCONN  : our watch was disconnected
     *   -ETIMEDOUT : our watch is still valid, but we may have missed
     *                a notify event.
     *
     * @param cookie the watcher with the problem
     * @param err error
     */
    // 会话出错后可能丢失通知，应重新核对对象状态并按需重建监听。
    virtual void handle_error(uint64_t cookie, int err) = 0;
  };

  // 每笔对象请求独占一个完成对象，提交结果、请求结果和回调退出分别判断。
  struct CEPH_RADOS_API AioCompletion {
    // 保存传入的实现指针，构造本身不会提交请求。
    AioCompletion(AioCompletionImpl *pc_) : pc(pc_) {}
    // 析构时交还调用方持有的实现引用，已经排队的回调另持引用。
    ~AioCompletion();
    // 提交前在完成锁下登记回调及参数，回调将在锁外运行。
    int set_complete_callback(void *cb_arg, callback_t cb);
    // 旧安全回调在普通写完成任务中排在完成回调之后。
    int set_safe_callback(void *cb_arg, callback_t cb)
      __attribute__ ((deprecated));
    /// Request immediate cancellation as if by IoCtx::aio_cancel().
    // 尚未关联上下文时直接返回零，否则按事务编号尝试取消。
    int cancel();
    // 只等 complete 置位，请求出错也会唤醒等待者，返回零不代表操作成功。
    int wait_for_complete();
    // 当前实现与等待 complete 共用同一条件。
    int wait_for_safe() __attribute__ ((deprecated));
    // 还要等两个回调槽在执行后被清空，不能在本次回调中等待自身。
    int wait_for_complete_and_cb();
    // 兼容接口同样等待完成和回调退出。
    int wait_for_safe_and_cb() __attribute__ ((deprecated));
    // 加锁读取完成位，返回真后仍须检查操作结果。
    bool is_complete();
    // 旧查询不会额外检查一次介质状态。
    bool is_safe() __attribute__ ((deprecated));
    // 回调在锁外执行，返回后才加锁清空两个槽，此查询同时检查完成位和空槽。
    bool is_complete_and_cb();
    // 与 is_complete_and_cb 共用完成判据。
    bool is_safe_and_cb() __attribute__ ((deprecated));
    // 读取锁保护下的最终结果，初始值也是零，应先确认已经完成。
    int get_return_value();
    // 旧接口宽度可能截断对象版本。
    int get_version() __attribute__ ((deprecated));
    // 读取本次请求的完整版本号，禁用读版本回填时普通读留下的最大值不能用于版本断言。
    uint64_t get_version64();
    // 删除外层对象并触发析构，调用之后不得再访问该指针。
    void release();
    // 写序号划定 flush 范围，取消用的是首次提交回填的 tid，重提后该编号可能已失效。
    AioCompletionImpl *pc;
  };

  // 池管理操作有独立的完成对象，不进入普通对象的写队列。
  struct CEPH_RADOS_API PoolAsyncCompletion {
    // 接入已创建的池请求状态，等待与回调共用它。
    PoolAsyncCompletion(PoolAsyncCompletionImpl *pc_) : pc(pc_) {}
    // 析构时标记调用方已经释放此完成对象。
    ~PoolAsyncCompletion();
    // 在提交池操作之前登记回调和透传参数。
    int set_callback(void *cb_arg, callback_t cb);
    // 等待 done 置位，唤醒时用户回调可能还在执行。
    int wait();
    // 只检查池操作是否结束，不表示创建或删除已经成功。
    bool is_complete();
    // 完成后读取池管理请求的实际返回码。
    int get_return_value();
    // 释放外层对象，不能用它代替等待。
    void release();
    // 内部锁保护结果、完成位和回调登记信息。
    PoolAsyncCompletionImpl *pc;
  };

  /**
   * These are per-op flags which may be different among
   * ops added to an ObjectOperation.
   */
  // 子操作标志沿用 C 接口的位值，经转换后只影响最近追加的一步。
  enum ObjectOperationFlags {
    // 创建时要求不存在同名对象。
    OP_EXCL =   LIBRADOS_OP_FLAG_EXCL,
    // 允许此步骤失败而整笔操作继续，仍要关注单步结果。
    OP_FAILOK = LIBRADOS_OP_FLAG_FAILOK,
    // 提示当前读写偏移分散。
    OP_FADVISE_RANDOM = LIBRADOS_OP_FLAG_FADVISE_RANDOM,
    // 提示本次数据按顺序访问。
    OP_FADVISE_SEQUENTIAL = LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL,
    // 预计近期仍会访问这批数据。
    OP_FADVISE_WILLNEED = LIBRADOS_OP_FLAG_FADVISE_WILLNEED,
    // 提示短期内无需保留这批数据。
    OP_FADVISE_DONTNEED = LIBRADOS_OP_FLAG_FADVISE_DONTNEED,
    // 当前客户端不预计复用本次数据。
    OP_FADVISE_NOCACHE = LIBRADOS_OP_FLAG_FADVISE_NOCACHE,
  };

  // 由单个类方法的结果处理器接收该步输出。
  class CEPH_RADOS_API ObjectOperationCompletion {
  public:
    // 允许经基类指针回收派生处理器。
    virtual ~ObjectOperationCompletion() {}
    // 按本步返回码解释输出缓冲区，整笔请求另有完成状态。
    virtual void handle_completion(int r, bufferlist& outbl) = 0;
  };

  /**
   * These flags apply to the ObjectOperation as a whole.
   *
   * Prior to octopus BALANCE_READS and LOCALIZE_READS should only
   * be used when reading from data you're certain won't change, like
   * a snapshot, or where eventual consistency is ok.  Since octopus
   * (get_min_compatible_osd() >= CEPH_RELEASE_OCTOPUS) both are safe
   * for general use.
   *
   * ORDER_READS_WRITES will order reads the same way writes are
   * ordered (e.g., waiting for degraded objects).  In particular, it
   * will make a write followed by a read sequence be preserved.
   *
   * IGNORE_CACHE will skip the caching logic on the OSD that normally
   * handles promotion of objects between tiers.  This allows an operation
   * to operate (or read) the cached (or uncached) object, even if it is
   * not coherent.
   *
   * IGNORE_OVERLAY will ignore the pool overlay tiering metadata and
   * process the op directly on the destination pool.  This is useful
   * for CACHE_FLUSH and CACHE_EVICT operations.
   */
  // 提交时传入的策略适用于整笔操作，与最后一步的标志分开转换。
  enum ObjectOperationGlobalFlags {
    // 沿用默认路由及上下文附加策略。
    OPERATION_NOFLAG             = LIBRADOS_OPERATION_NOFLAG,
    // 允许在可读副本间分配流量，旧集群需留意一致性限制。
    OPERATION_BALANCE_READS      = LIBRADOS_OPERATION_BALANCE_READS,
    // 允许优先使用位置较近的读副本。
    OPERATION_LOCALIZE_READS     = LIBRADOS_OPERATION_LOCALIZE_READS,
    // 让读遵循写的排序要求，避免后续读越过先前写。
    OPERATION_ORDER_READS_WRITES = LIBRADOS_OPERATION_ORDER_READS_WRITES,
    // 跳过 OSD 的常规缓存处理，避免维护请求意外触发提升。
    OPERATION_IGNORE_CACHE       = LIBRADOS_OPERATION_IGNORE_CACHE,
    // 跳过对象读写锁，尝试刷回缓存时需配合使用。
    OPERATION_SKIPRWLOCKS        = LIBRADOS_OPERATION_SKIPRWLOCKS,
    // 忽略池覆盖关系，直接定位指定池。
    OPERATION_IGNORE_OVERLAY     = LIBRADOS_OPERATION_IGNORE_OVERLAY,
    // send requests to cluster despite the cluster or pool being
    // marked full; ops will either succeed (e.g., delete) or return
    // EDQUOT or ENOSPC
    // 即使池满也发起尝试，执行端仍可能拒绝分配空间。
    OPERATION_FULL_TRY           = LIBRADOS_OPERATION_FULL_TRY,
    // mainly for delete
    // 满池时请求强制执行，主要供删除等操作使用。
    OPERATION_FULL_FORCE	 = LIBRADOS_OPERATION_FULL_FORCE,
    // 直接操作当前对象，忽略对象重定向。
    OPERATION_IGNORE_REDIRECT	 = LIBRADOS_OPERATION_IGNORE_REDIRECT,
    // 要求按快照序列校验写入顺序。
    OPERATION_ORDERSNAP          = LIBRADOS_OPERATION_ORDERSNAP,
    // enable/allow return value and per-op return code/buffers
    // 允许写操作返回各步载荷和正值结果。
    OPERATION_RETURNVEC          = LIBRADOS_OPERATION_RETURNVEC,
  };

  /*
   * Alloc hint flags for the alloc_hint operation.
   */
  // 这些位描述对象的预计用途，由 set_alloc_hint2 交给后端。
  enum AllocHintFlags {
    // 预计写入集中于连续区间。
    ALLOC_HINT_FLAG_SEQUENTIAL_WRITE = 1,
    // 预计写偏移不连续。
    ALLOC_HINT_FLAG_RANDOM_WRITE = 2,
    // 预计读取按对象偏移推进。
    ALLOC_HINT_FLAG_SEQUENTIAL_READ = 4,
    // 预计读取会频繁跳转。
    ALLOC_HINT_FLAG_RANDOM_READ = 8,
    // 预计仅在尾部追加，未强制禁止覆盖。
    ALLOC_HINT_FLAG_APPEND_ONLY = 16,
    // 预计完成写入后不再修改。
    ALLOC_HINT_FLAG_IMMUTABLE = 32,
    // 提示对象会在短期内删除。
    ALLOC_HINT_FLAG_SHORTLIVED = 64,
    // 提示对象将长期保存。
    ALLOC_HINT_FLAG_LONGLIVED = 128,
    // 提示压缩可能有明显收益。
    ALLOC_HINT_FLAG_COMPRESSIBLE = 256,
    // 提示压缩预计难以节省空间。
    ALLOC_HINT_FLAG_INCOMPRESSIBLE = 512,
    // 提示后端按日志型访问模式考虑分配。
    ALLOC_HINT_FLAG_LOG = 1024,
  };

  /*
   * ObjectOperation : compound object operation
   * Batch multiple object operations into a single request, to be applied
   * atomically.
   */
  // 先构造同一对象上的有序动作，再由 IoCtx 绑定对象名并提交。
  class CEPH_RADOS_API ObjectOperation
  {
  public:
    // 为待提交的动作和输出位置建立空的内部记录。
    ObjectOperation();
    // 经基类销毁时一并回收操作实现。
    virtual ~ObjectOperation();

    // 禁止复制构造，避免两个构造器同时管理同一批输出处理器。
    ObjectOperation(const ObjectOperation&) = delete;
    // 赋值也不能复制内部操作的所有权。
    ObjectOperation& operator=(const ObjectOperation&) = delete;

    /**
     * Move constructor.
     * \warning A moved from ObjectOperation is invalid and may not be used for
     *          any purpose. This is a hard contract violation and will
     *          kill your program.
     */
    // 移动后源对象不再持有实现，不能继续向其中追加动作。
    ObjectOperation(ObjectOperation&&);
    // 先回收原实现，再接管来源的操作序列。
    ObjectOperation& operator =(ObjectOperation&&);

    // 返回已登记的子操作数量，与载荷字节数无关。
    size_t size();
    // 旧枚举入口转交整数掩码版本设置标志。
    void set_op_flags(ObjectOperationFlags flags) __attribute__((deprecated));
    //flag mean ObjectOperationFlags
    // 要求已有子操作，转换后的掩码覆盖最后一步原有的标志。
    void set_op_flags2(int flags);

    // 从 off 按字节比对，差异位置由单项返回值编码。
    void cmpext(uint64_t off, const bufferlist& cmp_bl, int *prval);
    // 用二进制值和指定关系检查扩展属性。
    void cmpxattr(const char *name, uint8_t op, const bufferlist& val);
    // 按无符号整数比较属性，区别于按字节串比较。
    void cmpxattr(const char *name, uint8_t op, uint64_t v);
   protected:
    // 只追加方法调用，不另外登记输出接收者。
    void exec_impl(const char *cls, const char *method, bufferlist& inbl);
    // 将方法载荷和单项状态分别写到调用方提供的位置。
    void exec_impl(const char *cls, const char *method, bufferlist& inbl, bufferlist *obl, int *prval);
    // 完成适配器调用处理器后会删除它，调用方不能再自行释放。
    void exec_impl(const char *cls, const char *method, bufferlist& inbl, ObjectOperationCompletion *completion);
   public:

    /**
     * Execute an OSD class method on an object
     * See IoCtx::exec() for general description.
     *
     * Add an exec to read OR write operation. Only read-only methods may be
     * added this way. Use ObjectWriteOperation::exec() for write methods.
     *
     * @param method the method as defined in cls/<class>/cls_<class>_ops.h
     * @param inbl where to find input
     * @param obl (optional) where to store output
     * @param prval (optional) storage for return value.
     * @param completion (optional) completion callback.
     */
    // 以方法标签限制读操作中允许调用的对象类方法。
    template <typename Tag, typename ClassID, typename... Args>
    void exec(const ClsMethod<Tag, ClassID>& method, Args&&... args) {
      // 编译期拒绝未标为只读的方法，防止通过读请求提交修改。
      static_assert(FlagTraits<Tag>::is_readonly,
          "Attempt to call a non-readonly class method as part of read. ");
      // 将类名、方法名和原始参数转给相应重载，此处只登记动作。
      exec_impl(method.cls, method.name, std::forward<Args>(args)...);
    }

    /**
     * Guard operation with a check that object version == ver
     *
     * @param ver [in] version to check
     */
    // 用预期版本约束后续动作，版本不符时整笔请求可被拒绝。
    void assert_version(uint64_t ver);

    /**
     * Guard operation with a check that the object already exists
     */
    // 添加存在性检查，使缺失对象在执行后续动作前报错。
    void assert_exists();

    /**
     * get key/value pairs for specified keys
     *
     * @param assertions [in] comparison assertions
     * @param prval [out] place error code in prval upon completion
     *
     * assertions has the form of mappings from keys to (comparison rval, assertion)
     * The assertion field may be CEPH_OSD_CMPXATTR_OP_[GT|LT|EQ].
     *
     * That is, to assert that the value at key 'foo' is greater than 'bar':
     *
     * ObjectReadOperation op;
     * int r;
     * map<string, pair<bufferlist, int> > assertions;
     * bufferlist bar(string('bar'));
     * assertions['foo'] = make_pair(bar, CEPH_OSD_CMP_XATTR_OP_GT);
     * op.omap_cmp(assertions, &r);
     */
    // 每个键分别携带比较值和关系，整个比较动作通过 prval 报告结果。
    void omap_cmp(
      const std::map<std::string, std::pair<bufferlist, int> > &assertions,
      int *prval);

  protected:
    // 内部操作序列与输出登记一起转移，移动后的源指针为空。
    ObjectOperationImpl* impl;
    friend class IoCtx;
    friend class Rados;
  };

  /*
   * ObjectWriteOperation : compound object write operation
   * Batch multiple object operations into a single request, to be applied
   * atomically.
   */
  // 组合单对象修改和条件检查，提交时统一确定写快照上下文。
  class CEPH_RADOS_API ObjectWriteOperation : public ObjectOperation
  {
  protected:
    // 旧时间指针已闲置，实际时间保存在内部操作实现中。
    time_t *unused;
  public:
    // 初始化兼容字段，未显式提供修改时间时由提交路径选取时间。
    ObjectWriteOperation() : unused(NULL) {}
    // 写操作使用基类析构释放构造状态。
    ~ObjectWriteOperation() override {}

    // 移交已登记的写动作，保留原有先后顺序。
    ObjectWriteOperation(ObjectWriteOperation&&) = default;
    // 由基类移动赋值替换当前待提交的写序列。
    ObjectWriteOperation& operator =(ObjectWriteOperation&&) = default;

    // 非空指针指向的秒级时间在设置时转换并保存。
    void mtime(time_t *pt);
    // 以 timespec 提供修改时间，保留秒以下精度。
    void mtime2(struct timespec *pts);

    // exclusive 为真时，同名对象已存在会导致创建失败。
    void create(bool exclusive);
    // 兼容重载忽略分类名称，创建语义仍由独占参数决定。
    void create(bool exclusive,
		const std::string& category); ///< NOTE: category is unused

    // 从指定字节偏移覆盖与缓冲区等长的数据。
    void write(uint64_t off, const bufferlist& bl);
    // 整体替换对象内容并去掉超出新长度的旧数据。
    void write_full(const bufferlist& bl);
    // 重复缓冲区模式直到覆盖 write_len 字节。
    void writesame(uint64_t off, uint64_t write_len,
		   const bufferlist& bl);
    // 以该步骤执行时的对象尾部为写入起点。
    void append(const bufferlist& bl);
    // 追加删除动作，执行时仍受前面断言约束。
    void remove();
    // 将参数解释为新的对象字节长度。
    void truncate(uint64_t off);
    // 将指定偏移和长度覆盖的字节区间清零。
    void zero(uint64_t off, uint64_t len);
    // 移除具名扩展属性，保留其余属性。
    void rmxattr(const char *name);
    // 将缓冲区的二进制内容设为属性值。
    void setxattr(const char *name, const bufferlist& bl);
    // 临时缓冲区也可作为属性输入，调用仍只构造子操作。
    void setxattr(const char *name, const bufferlist&& bl);
    // 按旧式 TMAP 命令流更新对象内的映射。
    void tmap_update(const bufferlist& cmdbl);
    // 用完整编码替换原有 TMAP 内容。
    void tmap_put(const bufferlist& bl);
    // 用自管理快照编号指定要恢复的对象版本。
    void selfmanaged_snap_rollback(uint64_t snapid);

    /**
     * Rollback an object to the specified snapshot id
     *
     * Used with pool snapshots
     *
     * @param snapid [in] snopshot id specified
     */
    // 池快照回滚也按编号定位，需先把快照名解析成编号。
    void snap_rollback(uint64_t snapid);

    /**
     * set keys and values according to map
     *
     * @param map [in] keys and values to set
     */
    // 批量设置给出的键值，未涉及的键保持原状。
    void omap_set(const std::map<std::string, bufferlist> &map);

    /**
     * set header
     *
     * @param bl [in] header to set
     */
    // 单独写入 OMAP 头部，无需把它编码成普通键。
    void omap_set_header(const bufferlist &bl);

    /**
     * Clears omap contents
     */
    // 清除对象的 OMAP 内容，不等同于删除对象。
    void omap_clear();

    /**
     * Clears keys in to_rm
     *
     * @param to_rm [in] keys to remove
     */
    // 仅删除集合中列出的键。
    void omap_rm_keys(const std::set<std::string> &to_rm);

    /**
     * Clears keys in the range [start, end)
     * 
     * @param start [in] start of key range to remove (inclusive)
     * @param end [in] end of key range to remove (exclusive)
     */
    // 按键序删除从 start 到 end 之前的记录，保留 end。
    void omap_rm_range(const std::string &start, const std::string &end);

    /**
     * Copy an object
     *
     * Copies an object from another location.  The operation is atomic in that
     * the copy either succeeds in its entirety or fails (e.g., because the
     * source object was modified while the copy was in progress).
     *
     * @param src source object name
     * @param src_ioctx ioctx for the source object
     * @param src_version current version of the source object
     * @param src_fadvise_flags the fadvise flags for source object
     */
    // 源上下文决定复制来源，源版本检查可防止复制期间的变化被忽略。
    void copy_from(const std::string& src, const IoCtx& src_ioctx,
		   uint64_t src_version, uint32_t src_fadvise_flags);

    /**
     * Copy an object
     *
     * Copies an object from another location.  The operation is atomic in that
     * the copy either succeeds in its entirety or fails (e.g., because the
     * source object was modified while the copy was in progress).  Instead of
     * copying truncate_seq and truncate_size from the source object it receives
     * these values as parameters.
     *
     * @param src source object name
     * @param src_ioctx ioctx for the source object
     * @param src_version current version of the source object
     * @param truncate_seq truncate sequence for the destination object
     * @param truncate_size truncate size for the destination object
     * @param src_fadvise_flags the fadvise flags for source object
     */
    // 额外传递截断序列和截断大小以约束复制时的数据范围。
    void copy_from2(const std::string& src, const IoCtx& src_ioctx,
		    uint64_t src_version, uint32_t truncate_seq,
		    uint64_t truncate_size, uint32_t src_fadvise_flags);

    /**
     * undirty an object
     *
     * Clear an objects dirty flag
     */
    // 清除缓存对象的脏标记，本动作本身不负责把数据刷回。
    void undirty();

    /**
     * Set allocation hint for an object
     *
     * @param expected_object_size expected size of the object, in bytes
     * @param expected_write_size expected size of writes to the object, in bytes
     * @param flags flags ()
     */
    // 以字节提示对象最终大小和典型写入量。
    void set_alloc_hint(uint64_t expected_object_size,
                        uint64_t expected_write_size);
    // 同时描述访问模式，实际空间分配仍由后端决定。
    void set_alloc_hint2(uint64_t expected_object_size,
			 uint64_t expected_write_size,
			 uint32_t flags);

    /**
     * Pin/unpin an object in cache tier
     *
     * @returns 0 on success, negative error code on failure
     */
    // 固定缓存对象以阻止常规淘汰。
    void cache_pin();
    // 解除固定后允许缓存策略再次选择该对象。
    void cache_unpin();

    /**
     * Extensible tier
     *
     * Set redirect target
     */
    // 将对象重定向到目标上下文中的指定对象和版本。
    void set_redirect(const std::string& tgt_obj, const IoCtx& tgt_ioctx,
		      uint64_t tgt_version, int flag = 0);
    // 请求从后端层提升对象到当前层。
    void tier_promote();
    // 移除当前对象的清单配置。
    void unset_manifest();

    friend class IoCtx;

    /**
     * Execute an OSD class method on an object
     * See IoCtx::exec() for general description.
     *
     * Add an exec to write operation. Read or Write exec methods are permitted.
     *
     * @param method the method as defined in cls/<class>/cls_<class>_ops.h
     * @param inbl where to find input
     * @param obl (optional) where to store output
     * @param prval (optional) storage for return value.
     * @param completion (optional) completion callback.
     */
    // 写操作允许登记会修改对象的类方法。
    template <typename Tag, typename ClassID, typename... Args>
    void exec(const ClsMethod<Tag, ClassID>& method, Args&&... args) {
      // Read or write operations are permitted, so allow this.
      // 转发方法标识及输出接收方式，实际执行仍需提交写操作。
      exec_impl(method.cls, method.name, std::forward<Args>(args)...);
    }
  };

  /*
   * ObjectReadOperation : compound object operation that return value
   * Batch multiple object operations into a single request, to be applied
   * atomically.
   */
  // 聚合同一对象上的查询，异步使用时各个输出位置都要保留到完成。
  class CEPH_RADOS_API ObjectReadOperation : public ObjectOperation
  {
  public:
    // 初始化空查询序列，尚未读取对象。
    ObjectReadOperation() {}
    // 析构时由基类回收查询构造器。
    ~ObjectReadOperation() override {}

    // 移动查询时一起移交各步登记的输出地址。
    ObjectReadOperation(ObjectReadOperation&&) = default;
    // 替换原查询序列，来源不再持有操作实现。
    ObjectReadOperation& operator =(ObjectReadOperation&&) = default;

    // 取得字节长度和秒级修改时间，单步状态写入 prval。
    void stat(uint64_t *psize, time_t *pmtime, int *prval);
    // 用高精度时间结构接收修改时间。
    void stat2(uint64_t *psize, struct timespec *pts, int *prval);
    // 按名称读取一个属性的二进制值。
    void getxattr(const char *name, bufferlist *pbl, int *prval);
    // 把所有属性按名称写入结果映射。
    void getxattrs(std::map<std::string, bufferlist> *pattrs, int *prval);
    // 登记读取区间，返回数据与该步执行状态分开保存。
    void read(size_t off, uint64_t len, bufferlist *pbl, int *prval);
    // 对给定范围分块校验，初值编码须与算法宽度一致。
    void checksum(rados_checksum_type_t type, const bufferlist &init_value_bl,
		  uint64_t off, size_t len, size_t chunk_size, bufferlist *pbl,
		  int *prval);

    /**
     * see aio_sparse_read()
     */
    // 稀疏读取只拼接有数据的区间，按偏移到长度的映射恢复原位置。
    void sparse_read(uint64_t off, uint64_t len, std::map<uint64_t,uint64_t> *m,
                     bufferlist *data_bl, int *prval,
                     uint64_t truncate_size = 0,
                     uint32_t truncate_seq = 0);

    /**
     * omap_get_vals: keys and values from the object omap
     *
     * Get up to max_return keys and values beginning after start_after
     *
     * @param start_after [in] list no keys smaller than start_after
     * @param max_return [in] list no more than max_return key/value pairs
     * @param out_vals [out] place returned values in out_vals on completion
     * @param prval [out] place error code in prval upon completion
     */
    // 旧接口从指定键之后取至多 max_return 对记录，不返回续页标志。
    void omap_get_vals(
      const std::string &start_after,
      uint64_t max_return,
      std::map<std::string, bufferlist> *out_vals,
      int *prval) __attribute__ ((deprecated));  // use v2

    /**
     * omap_get_vals: keys and values from the object omap
     *
     * Get up to max_return keys and values beginning after start_after
     *
     * @param start_after [in] list no keys smaller than start_after
     * @param max_return [in] list no more than max_return key/value pairs
     * @param out_vals [out] place returned values in out_vals on completion
     * @param prval [out] place error code in prval upon completion
     */
    // 依据 pmore 决定是否用末键继续读取下一页。
    void omap_get_vals2(
      const std::string &start_after,
      uint64_t max_return,
      std::map<std::string, bufferlist> *out_vals,
      bool *pmore,
      int *prval);

    /**
     * omap_get_vals: keys and values from the object omap
     *
     * Get up to max_return keys and values beginning after start_after
     *
     * @param start_after [in] list keys starting after start_after
     * @param filter_prefix [in] list only keys beginning with filter_prefix
     * @param max_return [in] list no more than max_return key/value pairs
     * @param out_vals [out] place returned values in out_vals on completion
     * @param prval [out] place error code in prval upon completion
     */
    // 对起始键之后的记录再按前缀筛选，旧接口不报告是否还有匹配项。
    void omap_get_vals(
      const std::string &start_after,
      const std::string &filter_prefix,
      uint64_t max_return,
      std::map<std::string, bufferlist> *out_vals,
      int *prval) __attribute__ ((deprecated));  // use v2

    /**
     * omap_get_vals2: keys and values from the object omap
     *
     * Get up to max_return keys and values beginning after start_after
     *
     * @param start_after [in] list keys starting after start_after
     * @param filter_prefix [in] list only keys beginning with filter_prefix
     * @param max_return [in] list no more than max_return key/value pairs
     * @param out_vals [out] place returned values in out_vals on completion
     * @param pmore [out] pointer to bool indicating whether there are more keys
     * @param prval [out] place error code in prval upon completion
     */
    // 续页时沿用过滤前缀并推进起始键，避免重复读取同一页。
    void omap_get_vals2(
      const std::string &start_after,
      const std::string &filter_prefix,
      uint64_t max_return,
      std::map<std::string, bufferlist> *out_vals,
      bool *pmore,
      int *prval);


    /**
     * omap_get_keys: keys from the object omap
     *
     * Get up to max_return keys beginning after start_after
     *
     * @param start_after [in] list keys starting after start_after
     * @param max_return [in] list no more than max_return keys
     * @param out_keys [out] place returned values in out_keys on completion
     * @param prval [out] place error code in prval upon completion
     */
    // 只列键以节省值的传输，起始键不包含在返回集合中。
    void omap_get_keys(const std::string &start_after,
                       uint64_t max_return,
                       std::set<std::string> *out_keys,
                       int *prval) __attribute__ ((deprecated)); // use v2

    /**
     * omap_get_keys2: keys from the object omap
     *
     * Get up to max_return keys beginning after start_after
     *
     * @param start_after [in] list keys starting after start_after
     * @param max_return [in] list no more than max_return keys
     * @param out_keys [out] place returned values in out_keys on completion
     * @param pmore [out] pointer to bool indicating whether there are more keys
     * @param prval [out] place error code in prval upon completion
     */
    // 同时取回键集合和剩余标志，max_return 按键数计。
    void omap_get_keys2(const std::string &start_after,
			uint64_t max_return,
			std::set<std::string> *out_keys,
			bool *pmore,
			int *prval);

    /**
     * omap_get_header: get header from object omap
     *
     * @param header [out] place header here upon completion
     * @param prval [out] place error code in prval upon completion
     */
    // 单独读取 OMAP 头部及该步的状态码。
    void omap_get_header(bufferlist *header, int *prval);

    /**
     * get key/value pairs for specified keys
     *
     * @param keys [in] keys to get
     * @param map [out] place key/value pairs found here on completion
     * @param prval [out] place error code in prval upon completion
     */
    // 仅查询给出的键，结果映射按实际返回的键组织。
    void omap_get_vals_by_keys(const std::set<std::string> &keys,
			       std::map<std::string, bufferlist> *map,
			       int *prval);

    /**
     * list_watchers: Get list watchers of object
     *
     * @param out_watchers [out] place returned values in out_watchers on completion
     * @param prval [out] place error code in prval upon completion
     */
    // 取得当前监听者列表，后续注册或注销可能改变它。
    void list_watchers(std::list<obj_watch_t> *out_watchers, int *prval);

    /**
     * list snapshot clones associated with a logical object
     *
     * This will include a record for each version of the object,
     * include the "HEAD" (which will have a cloneid of SNAP_HEAD).
     * Each clone includes a vector of snap ids for which it is
     * defined to exist.
     *
     * NOTE: this operation must be submitted from an IoCtx with a
     * read snapid of SNAP_DIR for reliable results.
     *
     * @param out_snaps [out] pointer to resulting snap_set_t
     * @param prval [out] place error code in prval upon completion
     */
    // 提交时应选择 SNAP_DIR，才能可靠列举当前版本和历史克隆关系。
    void list_snaps(snap_set_t *out_snaps, int *prval);

    /**
     * query dirty state of an object
     *
     * @param isdirty [out] pointer to resulting bool
     * @param prval [out] place error code in prval upon completion
     */
    // 判断缓存对象是否仍有未刷回的修改。
    void is_dirty(bool *isdirty, int *prval);

    /**
     * flush a cache tier object to backing tier; will block racing
     * updates.
     *
     * This should be used in concert with OPERATION_IGNORE_CACHE to avoid
     * triggering a promotion.
     */
    // 刷回期间阻塞竞争更新，配合忽略缓存策略避免触发提升。
    void cache_flush();

    /**
     * Flush a cache tier object to backing tier; will EAGAIN if we race
     * with an update.  Must be used with the SKIPRWLOCKS flag.
     *
     * This should be used in concert with OPERATION_IGNORE_CACHE to avoid
     * triggering a promotion.
     */
    // 尝试刷回须配合跳过读写锁，遇到并发更新可能返回 -EAGAIN。
    void cache_try_flush();

    /**
     * evict a clean cache tier object
     *
     * This should be used in concert with OPERATION_IGNORE_CACHE to avoid
     * triggering a promote on the OSD (that is then evicted).
     */
    // 淘汰干净的缓存副本，避免把未刷回的数据直接丢弃。
    void cache_evict();

    /**
     * Extensible tier
     *
     * set_chunk: make a chunk pointing a part of the source object at the target 
     * 		  object
     *
     * @param src_offset [in] source offset to indicate the start position of 
     * 				a chunk in the source object
     * @param src_length [in] source length to set the length of the chunk
     * @param tgt_oid    [in] target object's id to set a chunk
     * @param tgt_offset [in] the start position of the target object
     * @param flag       [in] flag for the source object
     *
     */
    // 将源字节区间映射到目标对象的指定偏移，目标池由另一上下文确定。
    void set_chunk(uint64_t src_offset, uint64_t src_length, const IoCtx& tgt_ioctx,
                   std::string tgt_oid, uint64_t tgt_offset, int flag = 0);
    /**
     * flush a manifest tier object to backing tier, performing deduplication;
     * will block racing updates.
     *
     * Invoking tier_flush() implicitly makes a manifest object even if
     * the target object is not manifest. 
     */
    // 将数据刷到后端层并执行去重，必要时建立对象清单。
    void tier_flush();
    /**
     * evict a manifest tier object to backing tier; will block racing
     * updates.
     */
    // 淘汰清单层中的对象，操作期间阻塞竞争更新。
    void tier_evict();
  };

  /**
   * @brief A handle to a RADOS pool used to perform I/O operations.
   *
   * Typical use (error checking omitted):
   * @code
   * IoCtx p;
   * rados.ioctx_create("my_pool", p);
   * p.stat("my_object", &size, &mtime);
   * @endcode
   *
   * IoCtx holds a pointer to its underlying implementation. The dup()
   * method performs a deep copy of this implementation, but the copy
   * construction and assignment operations perform shallow copies by
   * sharing that pointer.
   *
   * Function names starting with aio_ are asynchronous operations that
   * return immediately after submitting a request, and whose completions
   * are managed by the given AioCompletion pointer. The IoCtx's underlying
   * implementation is involved in the delivery of these completions, so
   * the caller must guarantee that its lifetime is preserved until then -
   * if not by preserving the IoCtx instance that submitted the request,
   * then by a copied/moved instance that shares the same implementation.
   *
   * @note Be sure to call watch_flush() prior to destroying any IoCtx
   * that is used for watch events to ensure that racing callbacks
   * have completed.
   */
  // 共享实现的句柄共用路由设置和写队列，异步完成前须保留实现的生命周期。
  class CEPH_RADOS_API IoCtx
  {
  public:
    // 默认句柄尚未绑定池，使用前要由客户端初始化。
    IoCtx();
    // 从 C 句柄取得同一实现的引用，两个入口共享上下文设置。
    static void from_rados_ioctx_t(rados_ioctx_t p, IoCtx &pool);
    /// Construct a shallow copy of rhs, sharing its underlying implementation.
    // 浅拷贝增加引用，任一副本更改命名空间都会影响另一方。
    IoCtx(const IoCtx& rhs);
    /// Assign a shallow copy of rhs, sharing its underlying implementation.
    // 交还旧引用后共享来源实现，来源须已绑定有效上下文。
    IoCtx& operator=(const IoCtx& rhs);
    /// Move construct from rhs, transferring its underlying implementation.
    // 转移实现指针，来源随即变成空句柄。
    IoCtx(IoCtx&& rhs) noexcept;
    /// Move assign from rhs, transferring its underlying implementation.
    // 先放下当前引用，再接收来源持有的引用。
    IoCtx& operator=(IoCtx&& rhs) noexcept;

    // 析构调用 close，不能据此推断所有异步回调已经退出。
    ~IoCtx();

    // 只判断实现指针是否存在，不检查集群可达性。
    bool is_valid() const;

    // Close our pool handle
    // 释放本句柄引用并置空，其他共享者仍可保留实现。
    void close();

    // deep copy
    // 新建实现并复制上下文设置，适合需要独立更改定位参数的调用方。
    void dup(const IoCtx& rhs);

    // set pool auid
    // 当前设置接口直接返回 -EOPNOTSUPP。
    int set_auid(uint64_t auid_)
      __attribute__ ((deprecated));

    // set pool auid
    // 旧异步设置在提交前即返回不支持，不会触发池操作回调。
    int set_auid_async(uint64_t auid_, PoolAsyncCompletion *c)
      __attribute__ ((deprecated));

    // get pool auid
    // 所有者查询已停用，不能依赖输出参数取得有效编号。
    int get_auid(uint64_t *auid_)
      __attribute__ ((deprecated));

    // 返回所属客户端的实例号，区别于当前池的编号。
    uint64_t get_instance_id() const;

    // 由池编号查询上下文对应的名称。
    std::string get_pool_name();

    // 旧接口直接返回是否要求对齐，不能单独报告查询错误。
    bool pool_requires_alignment();
    // 查询成功后才可依据 req 判断对齐要求。
    int pool_requires_alignment2(bool * req);
    // 旧接口直接给出对齐粒度，单位为字节。
    uint64_t pool_required_alignment();
    // 将错误码与对齐字节数分开返回。
    int pool_required_alignment2(uint64_t * alignment);

    // create an object
    // 独占创建用于检测同名对象冲突。
    int create(const std::string& oid, bool exclusive);
    // 分类参数已忽略，不能据此把同名对象隔离开。
    int create(const std::string& oid, bool exclusive,
	       const std::string& category); ///< category is unused

    /**
     * write bytes to an object at a specified offset
     *
     * NOTE: this call steals the contents of @param bl.
     */
    // 同步写从 off 开始使用 len 字节，调用前应保证输入数据足够。
    int write(const std::string& oid, bufferlist& bl, size_t len, uint64_t off);
    /**
     * append bytes to an object
     *
     * NOTE: this call steals the contents of @param bl.
     */
    // 在对象尾部追加指定字节数，重试前需考虑重复追加。
    int append(const std::string& oid, bufferlist& bl, size_t len);
    /**
     * replace object contents with provided data
     *
     * NOTE: this call steals the contents of @param bl.
     */
    // 同步替换整个对象的数据区，新长度由缓冲区决定。
    int write_full(const std::string& oid, bufferlist& bl);
    // 重复使用一份模式数据覆盖 write_len 字节。
    int writesame(const std::string& oid, bufferlist& bl,
		  size_t write_len, uint64_t off);
    // 按当前快照读取，实际返回字节数可能少于请求长度。
    int read(const std::string& oid, bufferlist& bl, size_t len, uint64_t off);
    // 按指定算法和分块大小计算校验，结果写入输出缓冲区。
    int checksum(const std::string& o, rados_checksum_type_t type,
		 const bufferlist &init_value_bl, size_t len, uint64_t off,
		 size_t chunk_size, bufferlist *pbl);
    // 删除当前定位信息对应的对象。
    int remove(const std::string& oid);
    // 删除时可额外指定整笔请求的策略。
    int remove(const std::string& oid, int flags);
    // 以字节指定新长度，缩短会丢弃尾部。
    int trunc(const std::string& oid, uint64_t size);
    // 只查询给定区间内的数据分布，映射以偏移为键、长度为值。
    int mapext(const std::string& o, uint64_t off, size_t len, std::map<uint64_t,uint64_t>& m);
    // 从指定位置比较数据，不匹配时返回值还携带差异位置。
    int cmpext(const std::string& o, uint64_t off, bufferlist& cmp_bl);
    // 同时读取有效区间及紧凑排列的数据，空洞由区间映射体现。
    int sparse_read(const std::string& o, std::map<uint64_t,uint64_t>& m, bufferlist& bl, size_t len, uint64_t off);
    // 读取一个具名属性，值按二进制缓冲区返回。
    int getxattr(const std::string& oid, const char *name, bufferlist& bl);
    // 一次读取目标对象的属性名称及对应值。
    int getxattrs(const std::string& oid, std::map<std::string, bufferlist>& attrset);
    // 将给定缓冲区写入指定扩展属性。
    int setxattr(const std::string& oid, const char *name, bufferlist& bl);
    // 删除一个属性，不影响对象数据区。
    int rmxattr(const std::string& oid, const char *name);
    // 读取逻辑字节数及秒级修改时间。
    int stat(const std::string& oid, uint64_t *psize, time_t *pmtime);
    // 用 timespec 返回修改时间，保留更细粒度。
    int stat2(const std::string& oid, uint64_t *psize, struct timespec *pts);
   protected:
    // IoCtx needs a distinction between ro and rw to pick the correct flags
    // for the operate call.
    // 以字符串形式的类名和方法名发起同步对象类调用。
    int exec_impl(const std::string& oid, const char *cls, const char *method,
                  bufferlist& inbl, bufferlist& outbl);
   public:
    /**
     * Execute an OSD class method on an object
     *
     * The OSD has a plugin mechanism for performing complicated
     * operations on an object atomically. These plugins are called
     * classes. This function allows librados users to call the custom
     * methods. The input and output formats are defined by the class.
     * Classes in ceph.git can be found in src/cls subdirectories
     *
     * Synchronous variant of exec. Only reads are permitted through this
     * interface.
     *
     * @param oid the object name
     * @param method the method as defined in cls/<class>/cls_<class>_ops.h
     * @param inbl where to find input
     * @param outbl where to store output
     * @returns return code (>=0 for success, otherwise stanard OSD errors)
     */
    // 对外以带类型的方法标识约束同步调用。
    template <typename Tag, typename ClassID>
    int exec(const std::string& oid, const ClsMethod<Tag, ClassID>& method, bufferlist& inbl, bufferlist& outbl) {
      // 编译期检查只读标签，修改型方法应通过写操作提交。
      static_assert(FlagTraits<Tag>::is_readonly,
          "Attempt to call a non-readonly class method as part of read. ");
      // 拆出方法标识并返回执行结果，输出数据由 outbl 接收。
      return exec_impl(oid, method.cls, method.name, inbl, outbl);
    }

    /**
     * modify object tmap based on encoded update sequence
     *
     * NOTE: this call steals the contents of @param bl
     */
    // 将编码好的旧式映射更新命令应用到对象。
    int tmap_update(const std::string& oid, bufferlist& cmdbl);

    // 从指定键之后读取一页键值，旧接口省略剩余标志。
    int omap_get_vals(const std::string& oid,
                      const std::string& start_after,
                      uint64_t max_return,
                      std::map<std::string, bufferlist> *out_vals);
    // 返回本页键值和是否还有下一页的判断。
    int omap_get_vals2(const std::string& oid,
		       const std::string& start_after,
		       uint64_t max_return,
		       std::map<std::string, bufferlist> *out_vals,
		       bool *pmore);
    // 按前缀过滤起始键之后的记录，最多返回指定条数。
    int omap_get_vals(const std::string& oid,
                      const std::string& start_after,
                      const std::string& filter_prefix,
                      uint64_t max_return,
                      std::map<std::string, bufferlist> *out_vals);
    // 分页时保持前缀一致，用 pmore 判断是否继续。
    int omap_get_vals2(const std::string& oid,
		       const std::string& start_after,
		       const std::string& filter_prefix,
		       uint64_t max_return,
		       std::map<std::string, bufferlist> *out_vals,
		       bool *pmore);
    // 只枚举键名，起始键自身不返回。
    int omap_get_keys(const std::string& oid,
                      const std::string& start_after,
                      uint64_t max_return,
                      std::set<std::string> *out_keys);
    // 读取有序键集合并通过 pmore 指示能否继续枚举。
    int omap_get_keys2(const std::string& oid,
		       const std::string& start_after,
		       uint64_t max_return,
		       std::set<std::string> *out_keys,
		       bool *pmore);
    // 读取独立于普通映射项的头部数据。
    int omap_get_header(const std::string& oid,
                        bufferlist *bl);
    // 给定键集合后只传回匹配的记录。
    int omap_get_vals_by_keys(const std::string& oid,
                              const std::set<std::string>& keys,
                              std::map<std::string, bufferlist> *vals);
    // 更新映射中指定的键值，保留其他记录。
    int omap_set(const std::string& oid,
                 const std::map<std::string, bufferlist>& map);
    // 单独替换映射头部，避免重写普通键值。
    int omap_set_header(const std::string& oid,
                        const bufferlist& bl);
    // 清空对象映射，保留对象数据区。
    int omap_clear(const std::string& oid);
    // 删除明确列出的键，适合清理不连续的记录。
    int omap_rm_keys(const std::string& oid,
                     const std::set<std::string>& keys);
    // 删除左闭右开区间内的映射项。
    int omap_rm_range(const std::string& oid,
                      const std::string& start,
                      const std::string& end);

    // 改变后续请求的读版本，普通写入要求当前版本为 HEAD。
    void snap_set_read(snap_t seq);
    // 提交自管理快照序列和现存快照列表，决定后续写要保留哪些版本。
    int selfmanaged_snap_set_write_ctx(snap_t seq, std::vector<snap_t>& snaps);

    // Create a snapshot with a given name
    // 在当前池中建立具名快照，作用范围覆盖池内对象。
    int snap_create(const char *snapname);

    // Look up a snapshot by name.
    // Returns 0 on success; error code otherwise
    // 先把快照名转换为编号，再用于选择读取版本。
    int snap_lookup(const char *snapname, snap_t *snap);

    // Gets a timestamp for a snap
    // 按编号获取池快照的创建时间，精度为秒。
    int snap_get_stamp(snap_t snapid, time_t *t);

    // Gets the name of a snap
    // 查询编号对应的名称以匹配按名称操作的接口。
    int snap_get_name(snap_t snapid, std::string *s);

    // Remove a snapshot from this pool
    // 删除具名快照，当前对象内容不会因此回滚。
    int snap_remove(const char *snapname);

    // 枚举当前池的快照编号，名称需另查。
    int snap_list(std::vector<snap_t> *snaps);

    // 从具名池快照恢复一个对象的当前版本。
    int snap_rollback(const std::string& oid, const char *snapname);

    // Deprecated name kept for backward compatibility - same as snap_rollback()
    // 旧接口同样只回滚指定对象。
    int rollback(const std::string& oid, const char *snapname)
      __attribute__ ((deprecated));

    // 为调用方管理的快照分配编号，写上下文需另外更新。
    int selfmanaged_snap_create(uint64_t *snapid);
    // 编号由异步完成路径写回，输出指针不能提前失效。
    void aio_selfmanaged_snap_create(uint64_t *snapid, AioCompletion *c);

    // 通过编号移除自管理快照。
    int selfmanaged_snap_remove(uint64_t snapid);
    // 先提交移除请求，再由完成对象报告实际成败。
    void aio_selfmanaged_snap_remove(uint64_t snapid, AioCompletion *c);

    // 按自管理快照编号恢复目标对象。
    int selfmanaged_snap_rollback(const std::string& oid, uint64_t snapid);

    // Advisory locking on rados objects.
    // 按对象和锁名申请独占访问，cookie 区分持有记录，duration 限定租期。
    int lock_exclusive(const std::string &oid, const std::string &name,
		       const std::string &cookie,
		       const std::string &description,
		       struct timeval * duration, uint8_t flags);

    // 共享锁要求各持有者使用一致的标签，凭各自的 cookie 释放。
    int lock_shared(const std::string &oid, const std::string &name,
		    const std::string &cookie, const std::string &tag,
		    const std::string &description,
		    struct timeval * duration, uint8_t flags);

    // 以本客户端登记的锁名和凭据解除持有关系。
    int unlock(const std::string &oid, const std::string &name,
	       const std::string &cookie);

    // 强制解锁还须给出目标客户端，以免只凭相同凭据选错持有者。
    int break_lock(const std::string &oid, const std::string &name,
		   const std::string &client, const std::string &cookie);

    // 同时查出锁模式、共享标签及当前持有者列表。
    int list_lockers(const std::string &oid, const std::string &name,
		     int *exclusive,
		     std::string *tag,
		     std::list<librados::locker_t> *lockers);


    /// Start enumerating objects for a pool. Errors are thrown as exceptions.
    // 从头构造对象迭代器，可传入编码后的筛选条件。
    NObjectIterator nobjects_begin(const bufferlist &filter=bufferlist());
    /// Start enumerating objects for a pool starting from a hash position.
    /// Errors are thrown as exceptions.
    // 从指定散列位置起扫描，适合按 PG 位置恢复遍历。
    NObjectIterator nobjects_begin(uint32_t start_hash_position,
                                   const bufferlist &filter=bufferlist());
    /// Start enumerating objects for a pool starting from cursor. Errors are
    /// thrown as exceptions.
    // 按先前保存的游标和过滤条件恢复对象枚举。
    NObjectIterator nobjects_begin(const librados::ObjectCursor& cursor,
                                   const bufferlist &filter=bufferlist());
    /// Iterator indicating the end of a pool
    // 返回共享结束哨兵，比较到达后不能再解引用。
    const NObjectIterator& nobjects_end() const;

    /// Get cursor for pool beginning
    // 取得区间枚举的首个边界。
    ObjectCursor object_list_begin();

    /// Get cursor for pool end
    // 取得最大位置作为扫描的结束边界。
    ObjectCursor object_list_end();

    /// Check whether a cursor is at the end of a pool
    // 检查游标是否已经越过全部可枚举对象。
    bool object_list_is_end(const ObjectCursor &oc);

    /// List some objects between two cursors
    // 在两游标之间按条数取一批对象，下一轮从 next 继续。
    int object_list(const ObjectCursor &start, const ObjectCursor &finish,
                    const size_t result_count,
                    const bufferlist &filter,
                    std::vector<ObjectItem> *result,
                    ObjectCursor *next);

    /// Generate cursors that include the N out of Mth slice of the pool
    // 按散列空间切出 m 段中的第 n 段，分段不保证对象数相同。
    void object_list_slice(
        const ObjectCursor start,
        const ObjectCursor finish,
        const size_t n,
        const size_t m,
        ObjectCursor *split_start,
        ObjectCursor *split_finish);

    /**
     * List available hit set objects
     *
     * @param uint32_t [in] hash position to query
     * @param c [in] completion
     * @param pls [out] list of available intervals
     */
    // 按散列值定位 PG，异步列出可读取的命中集合时间段。
    int hit_set_list(uint32_t hash, AioCompletion *c,
		     std::list< std::pair<time_t, time_t> > *pls);

    /**
     * Retrieve hit set for a given hash, and time
     *
     * @param hash [in] hash position
     * @param c [in] completion
     * @param stamp [in] time interval that falls within the hit set's interval
     * @param pbl [out] buffer to store the result in
     */
    // 按时间戳选定命中集合，完成后再读取编码结果。
    int hit_set_get(uint32_t hash, AioCompletion *c, time_t stamp,
		    bufferlist *pbl);

    // 上下文级版本可能随其他请求变化，异步操作应查询自己的完成对象。
    uint64_t get_last_version();

    // 使用当前读快照，超过 INT_MAX 字节在提交前返回 -EDOM。
    // 完成处理器借用 pbl 并从中取实际长度，确认完成前不要销毁或改写它。
    int aio_read(const std::string& oid, AioCompletion *c,
		 bufferlist *pbl, size_t len, uint64_t off);
    /**
     * Asynchronously read from an object at a particular snapshot
     *
     * This is the same as normal aio_read, except that it chooses
     * the snapshot to read from from its arguments instead of the
     * internal IoCtx state.
     *
     * The return value of the completion will be number of bytes read on
     * success, negative error code on failure.
     *
     * @param oid the name of the object to read from
     * @param c what to do when the read is complete
     * @param pbl where to store the results
     * @param len the number of bytes to read
     * @param off the offset to start reading from in the object
     * @param snapid the id of the snapshot to read from
     * @returns 0 on success, negative error code on failure
     */
    // 仅为本次读取显式选择快照，完成后按实际返回字节数消费数据。
    int aio_read(const std::string& oid, AioCompletion *c,
		 bufferlist *pbl, size_t len, uint64_t off, uint64_t snapid);
    // 按上下文读版本提交稀疏读，区间映射和数据缓冲区都要保留到完成。
    int aio_sparse_read(const std::string& oid, AioCompletion *c,
			std::map<uint64_t,uint64_t> *m, bufferlist *data_bl,
			size_t len, uint64_t off);
    /**
     * Asynchronously read existing extents from an object at a
     * particular snapshot
     *
     * This is the same as normal aio_sparse_read, except that it chooses
     * the snapshot to read from from its arguments instead of the
     * internal IoCtx state.
     *
     * m will be filled in with a map of extents in the object,
     * mapping offsets to lengths (in bytes) within the range
     * requested. The data for all of the extents are stored
     * back-to-back in offset order in data_bl.
     *
     * @param oid the name of the object to read from
     * @param c what to do when the read is complete
     * @param m where to store the map of extents
     * @param data_bl where to store the data
     * @param len the number of bytes to read
     * @param off the offset to start reading from in the object
     * @param snapid the id of the snapshot to read from
     * @returns 0 on success, negative error code on failure
     */
    // 读取指定快照的有效区间，按偏移顺序解释紧凑拼接的返回数据。
    int aio_sparse_read(const std::string& oid, AioCompletion *c,
			std::map<uint64_t,uint64_t> *m, bufferlist *data_bl,
			size_t len, uint64_t off, uint64_t snapid);
    /**
     * Asynchronously compare an on-disk object range with a buffer
     *
     * @param oid the name of the object to read from
     * @param c what to do when the read is complete
     * @param off object byte offset at which to start the comparison
     * @param cmp_bl buffer containing bytes to be compared with object contents
     * @returns 0 on success, negative error code on failure,
     *  (-MAX_ERRNO - mismatch_off) on mismatch
     */
    // 从给定偏移异步比较，首个差异位置需从完成结果解出。
    int aio_cmpext(const std::string& oid,
		   librados::AioCompletion *c,
		   uint64_t off,
		   bufferlist& cmp_bl);
    // 长度超过 UINT_MAX/2 或选中只读快照时直接返回错误，尚未登记在途写。
    // prepare_write_op 把 len 写入操作范围，整份 bl 作为载荷，调用方应让两者长度一致。
    // 写入先在上下文登记，再交给 Objecter，提交返回零时仍可能在等映射。
    // 若定位时发现池已标记为 EIO，Objecter 会在分配 tid 前以 -EIO 完成请求。
    // 正常回包由 Objecter 移出完成处理器并解开会话锁，再交给 C_aio_Complete 发布结果。
    int aio_write(const std::string& oid, AioCompletion *c, const bufferlist& bl,
		  size_t len, uint64_t off);
    // 把追加操作纳入同一写序列，重复发起可能让相同数据追加两次。
    int aio_append(const std::string& oid, AioCompletion *c, const bufferlist& bl,
		  size_t len);
    // 以缓冲区长度替换对象，超长和只读快照错误均在入队前返回。
    int aio_write_full(const std::string& oid, AioCompletion *c, const bufferlist& bl);
    // 模式不能为空且总长度必须是其整数倍，否则长度检查通过后仍会返回 -EINVAL。
    int aio_writesame(const std::string& oid, AioCompletion *c, const bufferlist& bl,
		      size_t write_len, uint64_t off);

    /**
     * Asynchronously remove an object
     *
     * Queues the remove and returns.
     *
     * The return value of the completion will be 0 on success, negative
     * error code on failure.
     *
     * @param oid the name of the object
     * @param c what to do when the remove is safe and complete
     * @returns 0 on success, -EROFS if the io context specifies a snap_seq
     * other than SNAP_HEAD
     */
    // 删除也占用在途写序号，完成结果才说明对象是否成功删除。
    int aio_remove(const std::string& oid, AioCompletion *c);
    // 将额外标志传给删除路径，历史快照下仍会立即返回 -EROFS。
    int aio_remove(const std::string& oid, AioCompletion *c, int flags);

    /**
     * Wait for all currently pending aio writes to be safe.
     *
     * @returns 0 on success, negative error code on failure
     */
    // 锁内记下写序号，等待队列为空或队首序号更大，后发写不会延长等待范围。
    // 当前实现只等写项移出队列，不汇总错误，也不以用户回调退出为返回条件。
    int aio_flush();

    /**
     * Schedule a callback for when all currently pending
     * aio writes are safe. This is a non-blocking version of
     * aio_flush().
     *
     * @param c what to do when the writes are safe
     * @returns 0 on success, negative error code on failure
     */
    // 记下当前写序号，队列为空或队首越过该序号时，向 finish_strand 排入完成任务。
    int aio_flush_async(AioCompletion *c);
    // 属性输出由完成路径写回，调用方须保持缓冲区有效。
    int aio_getxattr(const std::string& oid, AioCompletion *c, const char *name, bufferlist& bl);
    // 返回映射在请求完成前仍可能被填充，不能提前遍历。
    int aio_getxattrs(const std::string& oid, AioCompletion *c, std::map<std::string, bufferlist>& attrset);
    // 异步提交属性值，完成后再确认是否写入成功。
    int aio_setxattr(const std::string& oid, AioCompletion *c, const char *name, bufferlist& bl);
    // 指定一个属性发起删除，最终状态由完成对象报告。
    int aio_rmxattr(const std::string& oid, AioCompletion *c, const char *name);
    // 完成成功后读取对象字节数及秒级修改时间。
    int aio_stat(const std::string& oid, AioCompletion *c, uint64_t *psize, time_t *pmtime);
    // 用 timespec 接收异步查询的高精度修改时间。
    int aio_stat2(const std::string& oid, AioCompletion *c, uint64_t *psize, struct timespec *pts);

    /**
     * Request immediate cancellation with error code -ECANCELED
     * if the operation hasn't already completed.
     *
     * @param c completion handle
     * @returns 0 on success, negative error code on failure
     */
    // 取消与正常回包竞争，找不到原 tid 也可返回零，须检查请求是否以 -ECANCELED 完成。
    int aio_cancel(AioCompletion *c);


  private:
    // 把类方法及输出缓冲区关联到本次完成对象。
    int aio_exec_impl(const std::string& oid, AioCompletion *c, const char *cls, const char *method,
            bufferlist& inbl, bufferlist *outbl);
  public:
    /**
     * Execute an OSD class method on an object
     * See exec() for general description.
     *
     * Asynchronous variant of exec. Only exec reads are permitted.
     *
     * @param oid the object name
     * @param c aio completion
     * @param method the method as defined in cls/<class>/cls_<class>_ops.h
     * @param inbl where to find input
     * @param outbl where to store output
     */
    // 以类型化方法标识发起异步对象类读取。
    template <typename Tag, typename ClassID>
    int aio_exec(const std::string& oid, AioCompletion *c,
          const ClsMethod<Tag, ClassID>& method, bufferlist& inbl, bufferlist *outbl) {
      // 在编译时阻止写方法进入异步只读入口。
      static_assert(FlagTraits<Tag>::is_readonly,
          "Attempt to call a non-readonly class method as part of read. ");

      // 此处返回提交状态，输出缓冲区须一直保留到请求完成。
      return aio_exec_impl(oid, c, method.cls, method.name, inbl, outbl);
    }

    /*
     * asynchronous version of unlock
     */
    // 按锁名和凭据异步解锁，不能凭提交成功判断锁已释放。
    int aio_unlock(const std::string &oid, const std::string &name,
	           const std::string &cookie, AioCompletion *c);

    // compound object operations
    // 同步提交单对象写序列，使用上下文的写快照设置。
    int operate(const std::string& oid, ObjectWriteOperation *op);
    // 额外标志控制整笔写请求，不能代替每一步的标志。
    int operate(const std::string& oid, ObjectWriteOperation *op, int flags);
    // 在复合写入提交时传递调用方提供的跟踪上下文。
    int operate(const std::string& oid, ObjectWriteOperation *op, int flags, const jspan_context *trace_info);
    // 同步执行读序列，聚合输出与各子操作独立登记的结果分开接收。
    int operate(const std::string& oid, ObjectReadOperation *op, bufferlist *pbl);
    // 为整笔复合读指定副本选择等策略。
    int operate(const std::string& oid, ObjectReadOperation *op, bufferlist *pbl, int flags);
    // 移动后失去实现的操作会直接返回 -EINVAL，有效写序列经 prepare_mutate_op 提交。
    int aio_operate(const std::string& oid, AioCompletion *c, ObjectWriteOperation *op);
    // 将请求级策略转换成 OSD 标志，同一批修改共用一个完成对象。
    int aio_operate(const std::string& oid, AioCompletion *c, ObjectWriteOperation *op, int flags);
    // 带跟踪上下文提交整组写，仍须由完成对象判断最终结果。
    int aio_operate(const std::string& oid, AioCompletion *c, ObjectWriteOperation *op, int flags, const jspan_context *trace_info);
    /**
     * Schedule an async write operation with explicit snapshot parameters
     *
     * This is the same as the first aio_operate(), except that it
     * gets the snapshot context from its arguments instead of the
     * IoCtx internal state.
     *
     * @param oid the object to operate on
     * @param c what to do when the operation is complete and safe
     * @param op which operations to perform
     * @param seq latest selfmanaged snapshot sequence number for this object
     * @param snaps currently existing selfmanaged snapshot ids for this object
     * @returns 0 on success, negative error code on failure
     */
    // 从显式序列和列表构造本次写的快照上下文，不改写共享设置。
    int aio_operate(const std::string& oid, AioCompletion *c,
		    ObjectWriteOperation *op, snap_t seq,
		    std::vector<snap_t>& snaps);
    // 为指定快照上下文的复合写附带跟踪信息。
    int aio_operate(const std::string& oid, AioCompletion *c,
        ObjectWriteOperation *op, snap_t seq,
        std::vector<snap_t>& snaps,
        const blkin_trace_info *trace_info);
    // 同时传入本次写的快照集合和全局策略，后者在提交前转换。
    int aio_operate(const std::string& oid, AioCompletion *c,
        ObjectWriteOperation *op, snap_t seq,
        std::vector<snap_t>& snaps, int flags,
        const blkin_trace_info *trace_info);
    // 复合读经 aio_operate_read 提交，不加入异步写等待队列。
    int aio_operate(const std::string& oid, AioCompletion *c,
		    ObjectReadOperation *op, bufferlist *pbl);

    // 旧重载忽略 snapid 参数，实际读版本来自上下文。
    int aio_operate(const std::string& oid, AioCompletion *c,
		    ObjectReadOperation *op, snap_t snapid, int flags,
		    bufferlist *pbl)
      __attribute__ ((deprecated));

    // 将整笔读的策略与输出地址一并交给读请求，结果在完成后消费。
    int aio_operate(const std::string& oid, AioCompletion *c,
		    ObjectReadOperation *op, int flags,
		    bufferlist *pbl);
    // 带跟踪信息的读仍须保留各步的结果存放位置直到完成。
    int aio_operate(const std::string& oid, AioCompletion *c,
        ObjectReadOperation *op, int flags,
        bufferlist *pbl, const blkin_trace_info *trace_info);

    // watch/notify
    // 注册成功后保留监听句柄，用于检查状态和解除监听。
    int watch2(const std::string& o, uint64_t *handle,
	       librados::WatchCtx2 *ctx);
    // 为监听会话指定超时秒数，通知发送期限另行设置。
    int watch3(const std::string& o, uint64_t *handle,
	       librados::WatchCtx2 *ctx, uint32_t timeout);
    // 完成对象只通知注册结果，以后的通知由 WatchCtx2 接收。
    int aio_watch(const std::string& o, AioCompletion *c, uint64_t *handle,
	       librados::WatchCtx2 *ctx);
    // 异步注册时指定超时，保存句柄的地址必须有效到注册完成。
    int aio_watch2(const std::string& o, AioCompletion *c, uint64_t *handle,
	       librados::WatchCtx2 *ctx, uint32_t timeout);
    // 按句柄注销监听，销毁回调对象前还须等已排队的通知退出。
    int unwatch2(uint64_t handle);
    // 用完成对象接收注销结果，监听回调另由 watch_flush 排空。
    int aio_unwatch(uint64_t handle, AioCompletion *c);
    /**
     * Send a notify event to watchers
     *
     * Upon completion the pbl bufferlist reply payload will be
     * encoded like so:
     *
     *    le32 num_acks
     *    {
     *      le64 gid     global id for the client (for client.1234 that's 1234)
     *      le64 cookie  cookie for the client
     *      le32 buflen  length of reply message buffer
     *      u8 * buflen  payload
     *    } * num_acks
     *    le32 num_timeouts
     *    {
     *      le64 gid     global id for the client
     *      le64 cookie  cookie for the client
     *    } * num_timeouts
     *
     *
     */
    // 非零超时按毫秒传入并换算成整秒，超时后仍可解析已经收到的回复。
    int notify2(const std::string& o,   ///< object
		bufferlist& bl,         ///< optional broadcast payload
		uint64_t timeout_ms,    ///< timeout (in ms)
		bufferlist *pbl);       ///< reply buffer
    // 异步通知的结果和应答数据在完成后读取，发送成功不等于全部监听者已确认。
    int aio_notify(const std::string& o,   ///< object
                   AioCompletion *c,       ///< completion when notify completes
                   bufferlist& bl,         ///< optional broadcast payload
                   uint64_t timeout_ms,    ///< timeout (in ms)
                   bufferlist *pbl);       ///< reply buffer
   /*
    * Decode a notify response into acks and timeout vectors.
    */
    // 将回复按已确认和超时两类拆开，便于逐个核对监听者。
    void decode_notify_response(bufferlist &bl,
                                std::vector<librados::notify_ack_t> *acks,
                                std::vector<librados::notify_timeout_t> *timeouts);

    // 查询当前对象的监听者，结果只反映查询时的注册状态。
    int list_watchers(const std::string& o, std::list<obj_watch_t> *out_watchers);
    // 列出对象快照及其克隆关系，读取目录视图时使用 SNAP_DIR。
    int list_snaps(const std::string& o, snap_set_t *out_snaps);
    // 设置默认通知超时，单位为秒。
    void set_notify_timeout(uint32_t timeout);

    /// acknowledge a notify we received.
    // 使用本次通知编号和监听句柄确认收到消息，可附加回复数据。
    void notify_ack(const std::string& o, ///< watched object
		    uint64_t notify_id,   ///< notify id
		    uint64_t cookie,      ///< our watch handle
		    bufferlist& bl);      ///< optional reply payload

    /***
     * check on watch validity
     *
     * Check if a watch is valid.  If so, return the number of
     * milliseconds since we last confirmed its liveness.  If there is
     * a known error, return it.
     *
     * If there is an error, the watch is no longer valid, and should
     * be destroyed with unwatch().  The user is still interested in
     * the object, a new watch should be created with watch().
     *
     * @param cookie watch handle
     * @returns ms since last confirmed valid, or error
     */
    // 负值报告监听错误，非负值表示距上次确认正常的毫秒数。
    int watch_check(uint64_t cookie);

    // old, deprecated versions
    // 旧监听接口由 WatchCtx 接收通知，缺少独立错误回调。
    int watch(const std::string& o, uint64_t ver, uint64_t *cookie,
	      librados::WatchCtx *ctx) __attribute__ ((deprecated));
    // 旧通知接口不提供逐个监听者的应答缓冲区。
    int notify(const std::string& o, uint64_t ver, bufferlist& bl)
      __attribute__ ((deprecated));
    // 旧注销签名同时接收对象名和监听句柄。
    int unwatch(const std::string& o, uint64_t cookie)
      __attribute__ ((deprecated));

    /**
     * Set allocation hint for an object
     *
     * This is an advisory operation, it will always succeed (as if it
     * was submitted with a OP_FAILOK flag set) and is not guaranteed
     * to do anything on the backend.
     *
     * @param o the name of the object
     * @param expected_object_size expected size of the object, in bytes
     * @param expected_write_size expected size of writes to the object, in bytes
     * @returns 0 on success, negative error code on failure
     */
    // 以字节提示对象最终大小和典型写入量，后端可按自身策略分配。
    int set_alloc_hint(const std::string& o,
                       uint64_t expected_object_size,
                       uint64_t expected_write_size);
    // 用附加标志描述未来访问模式，不能据此认定已预留空间。
    int set_alloc_hint2(const std::string& o,
			uint64_t expected_object_size,
			uint64_t expected_write_size,
			uint32_t flags);

    // assert version for next sync operations
    // 暂存非零版本断言，支持该断言的构造路径取出后会清零。
    void set_assert_version(uint64_t ver);

    /**
     * Pin/unpin an object in cache tier
     *
     * @param o the name of the object
     * @returns 0 on success, negative error code on failure
     */
    // 固定缓存中的目标对象，避免被常规淘汰。
    int cache_pin(const std::string& o);
    // 撤销固定使对象重新具备被淘汰的条件。
    int cache_unpin(const std::string& o);

    // 允许从只读上下文句柄查询池名。
    std::string get_pool_name() const;

    // 非空定位键替代默认散列输入，读写同一对象时要保持一致。
    void locator_set_key(const std::string& key);
    // 切换后续请求的命名空间，普通拷贝共享这项设置。
    void set_namespace(const std::string& nspace);
    // 取当前命名空间的副本供后续恢复。
    std::string get_namespace() const;

    // 池编号与对象名一起参与目标定位。
    int64_t get_id();

    // deprecated versions
    // 旧接口直接返回对象散列值，不能另行报告映射错误。
    uint32_t get_object_hash_position(const std::string& oid)
      __attribute__ ((deprecated));
    // 旧接口直接返回映射到 PG 后的位置。
    uint32_t get_object_pg_hash_position(const std::string& oid)
      __attribute__ ((deprecated));

    // 分开返回查询状态和对象散列位置。
    int get_object_hash_position2(const std::string& oid, uint32_t *hash_position);
    // 依据当前池布局取得对象所在 PG 的散列位置。
    int get_object_pg_hash_position2(const std::string& oid, uint32_t *pg_hash_position);

    // 从所属客户端借用配置环境。
    config_t cct();

    // 旧接口也会在本上下文附加 FULL_TRY。
    void set_osdmap_full_try()
      __attribute__ ((deprecated));
    // 旧撤销接口只清除 FULL_TRY 这一位。
    void unset_osdmap_full_try()
      __attribute__ ((deprecated));

    // 检查上下文是否启用满池尝试，与集群是否已满无关。
    bool get_pool_full_try();
    // 满池时仍尝试提交，执行端可返回配额或空间错误。
    void set_pool_full_try();
    // 恢复默认满池处理，其他附加位保持不变。
    void unset_pool_full_try();

    // 为当前池启用应用，force 决定是否强制允许与已有应用共存。
    int application_enable(const std::string& app_name, bool force);
    // 异步启用走池管理完成路径，不能通过对象写 flush 等待。
    int application_enable_async(const std::string& app_name,
                                 bool force, PoolAsyncCompletion *c);
    // 将当前池已启用的应用名称写入集合。
    int application_list(std::set<std::string> *app_names);
    // 在给定应用的元数据中查找一个键。
    int application_metadata_get(const std::string& app_name,
                                 const std::string &key,
                                 std::string *value);
    // 设置池级应用元数据，对象扩展属性不受影响。
    int application_metadata_set(const std::string& app_name,
                                 const std::string &key,
                                 const std::string& value);
    // 从指定应用中移除一项元数据。
    int application_metadata_remove(const std::string& app_name,
                                    const std::string &key);
    // 按键值映射取回应用的全部元数据。
    int application_metadata_list(const std::string& app_name,
                                  std::map<std::string, std::string> *values);

    // 启用后 get_objver_for_read 将版本设为最大值并省略回填，不能拿它做版本断言。
    void set_no_version_on_read(bool b);

  private:
    /* You can only get IoCtx instances from Rados */
    // 从已有池实现构造句柄，访问入口由客户端控制。
    IoCtx(IoCtxImpl *io_ctx_impl_);

    friend class Rados; // Only Rados can use our private constructor to create IoCtxes.
    friend class libradosstriper::RadosStriper; // Striper needs to see our IoCtxImpl
    friend class ObjectWriteOperation;  // copy_from needs to see our IoCtxImpl
    friend class ObjectReadOperation;  // set_chunk needs to see our IoCtxImpl

    // 引用计数管理的实现持有定位信息、写序号和等待者。
    IoCtxImpl *io_ctx_impl;
  };

  struct CEPH_RADOS_API PlacementGroup {
    PlacementGroup();
    PlacementGroup(const PlacementGroup&);
    ~PlacementGroup();
    bool parse(const char*);
    std::unique_ptr<PlacementGroupImpl> impl;
  };

  CEPH_RADOS_API std::ostream& operator<<(std::ostream&, const PlacementGroup&);

  // 集群句柄负责初始化连接并为各池创建共享客户端的访问上下文。
  class CEPH_RADOS_API Rados
  {
  public:
    static void version(int *major, int *minor, int *extra);

    // 默认构造尚无客户端，需初始化后再连接。
    Rados();
    // 复用已有池上下文的客户端并增加引用，无需另建连接。
    explicit Rados(IoCtx& ioctx);
    // 析构沿 shutdown 路径交还客户端引用。
    ~Rados();
    // 用 C 集群句柄替换原客户端，并为非空来源增加引用。
    static void from_rados_t(rados_t cluster, Rados &rados);

    // 使用客户端短标识初始化配置，尚未建立集群连接。
    int init(const char * const id);
    // 显式提供实体全名、集群名和初始化标志。
    int init2(const char * const name, const char * const clustername,
	      uint64_t flags);
    // 复用调用方已有的配置环境初始化客户端。
    int init_with_context(config_t cct_);
    // 取得当前客户端的配置环境供其他初始化入口复用。
    config_t cct();
    // 使用已装载的配置建立连接，成功后再创建池上下文。
    int connect();
    // 最后一个客户端引用交还时才关闭并删除底层客户端。
    void shutdown();

    /// Set the name suffix for the objecter admin socket command.
    /// Call before connect(). If non-empty, the command will be
    /// registered as "objecter_requests.<name>" instead of "objecter_requests".
    void set_objecter_admin_socket_name(std::string name);

    // 注销监听后排空已排队的监听回调，再释放回调对象。
    int watch_flush();
    // 将监听回调排空的通知交给独立完成对象。
    int aio_watch_flush(AioCompletion*);
    // 连接之前从指定配置文件加载选项。
    int conf_read_file(const char * const path) const;
    // 从应用命令行参数提取客户端配置。
    int conf_parse_argv(int argc, const char ** argv) const;
    // 将未消费的命令行选项交还应用解析。
    int conf_parse_argv_remainder(int argc, const char ** argv,
				  const char ** remargv) const;
    // 解析指定环境变量中的配置参数。
    int conf_parse_env(const char *env) const;
    // 按名称修改配置项，返回值表明设置是否被接受。
    int conf_set(const char *option, const char *value);
    // 成功时将配置项的文本表示写入 val。
    int conf_get(const char *option, std::string &val);

    // 为服务实例登记名称和元数据，后续状态更新沿用该身份。
    int service_daemon_register(
      const std::string& service,  ///< service name (e.g., 'rgw')
      const std::string& name,     ///< daemon name (e.g., 'gwfoo')
      const std::map<std::string,std::string>& metadata); ///< static metadata about daemon
    // 将新的状态映射移交给客户端上报。
    int service_daemon_update_status(
      std::map<std::string,std::string>&& status);

    // 使用默认放置策略同步创建命名池。
    int pool_create(const char *name);
    // 兼容入口只接受默认所有者编号，其他值返回 -EINVAL。
    int pool_create(const char *name, uint64_t auid)
      __attribute__ ((deprecated));
    // 先校验旧所有者参数，再按指定 CRUSH 规则建池。
    int pool_create(const char *name, uint64_t auid, uint8_t crush_rule)
      __attribute__ ((deprecated));
    // 直接指定新池的放置规则编号。
    int pool_create_with_rule(const char *name, uint8_t crush_rule);
    // 提交建池请求后从 PoolAsyncCompletion 取得执行结果。
    int pool_create_async(const char *name, PoolAsyncCompletion *c);
    // 非默认所有者在本地被拒绝，此时不能等待建池回调。
    int pool_create_async(const char *name, uint64_t auid, PoolAsyncCompletion *c)
      __attribute__ ((deprecated));
    // 指定规则也须通过旧所有者检查，提交失败仍需释放完成对象。
    int pool_create_async(const char *name, uint64_t auid, uint8_t crush_rule, PoolAsyncCompletion *c)
      __attribute__ ((deprecated));
    // 按规则异步建池，完成前不能假定新池已经可用。
    int pool_create_with_rule_async(const char *name, uint8_t crush_rule, PoolAsyncCompletion *c);
    // 由分层池编号查找对应的基础池编号。
    int pool_get_base_tier(int64_t pool, int64_t* base_tier);
    // 按池名请求删除整个池，影响其中的全部对象。
    int pool_delete(const char *name);
    // 异步删除的执行状态由池完成对象报告。
    int pool_delete_async(const char *name, PoolAsyncCompletion *c);
    // 按名称取得池编号，负值表示查找失败。
    int64_t pool_lookup(const char *name);
    // 按编号反查池名，成功后才能使用输出字符串。
    int pool_reverse_lookup(int64_t id, std::string *name);

    // 获取连接实例的唯一编号，供区分不同客户端。
    uint64_t get_instance_id();

    // 查询集群要求的最低 OSD 版本以判断副本读等能力。
    int get_min_compatible_osd(int8_t* require_osd_release);
    // 分别取得推导出的兼容版本和显式要求的客户端版本。
    int get_min_compatible_client(int8_t* min_compat_client,
                                  int8_t* require_min_compat_client);

    // 发送监视器命令，二进制结果与状态文本分别接收。
    int mon_command(std::string&& cmd, bufferlist&& inbl,
		    bufferlist *outbl, std::string *outs);
    // 将命令和输入载荷交给集群管理器。
    int mgr_command(std::string&& cmd, bufferlist&& inbl,
		    bufferlist *outbl, std::string *outs);
    // 按 OSD 编号将命令交给指定守护进程。
    int osd_command(int osdid, std::string&& cmd, bufferlist&& inbl,
                    bufferlist *outbl, std::string *outs);
    // 根据 PG 标识定位命令处理端。
    int pg_command(const char *pgstr, std::string&& cmd, bufferlist&& inbl,
                   bufferlist *outbl, std::string *outs);

    // 从池名创建上下文，成功后才替换调用方原有的池句柄。
    int ioctx_create(const char *name, IoCtx &pioctx);
    // 按池编号打开上下文，创建失败时保留原句柄。
    int ioctx_create2(int64_t pool_id, IoCtx &pioctx);

    // Features useful for test cases
    void test_blocklist_self(bool set);

    /* pool info */
    // 仅列出池名，适用于无需编号的调用方。
    int pool_list(std::list<std::string>& v);
    // 一并返回池编号与名称，避免逐个反查。
    int pool_list2(std::list<std::pair<int64_t, std::string> >& v);
    // 为指定池名批量取回统计信息，结果按池名索引。
    int get_pool_stats(std::list<std::string>& v,
		       stats_map& result);
    /// deprecated; use simpler form.  categories no longer supported.
    // 保留旧分类统计的嵌套输出结构，已不支持按分类统计。
    int get_pool_stats(std::list<std::string>& v,
		       std::map<std::string, stats_map>& stats);
    /// deprecated; categories no longer supported
    // 兼容签名仍接收分类名，不能依赖它筛选统计结果。
    int get_pool_stats(std::list<std::string>& v,
                       std::string& category,
		       std::map<std::string, stats_map>& stats);

    /// check if pool has or had selfmanaged snaps
    // 旧布尔结果无法独立表达查询失败。
    bool get_pool_is_selfmanaged_snaps_mode(const std::string& poolname)
      __attribute__ ((deprecated));
    // 区分查询错误与池是否曾使用自管理快照。
    int pool_is_in_selfmanaged_snaps_mode(const std::string& poolname);

    // 汇总整个集群的容量及对象数量，容量单位为 KiB。
    int cluster_stat(cluster_stat_t& result);
    // 取得集群唯一标识，便于核对连接目标。
    int cluster_fsid(std::string *fsid);

    /**
     * List inconsistent placement groups in the given pool
     *
     * @param pool_id the pool id
     * @param pgs [out] the inconsistent PGs
     */
    int get_inconsistent_pgs(int64_t pool_id,
                             std::vector<PlacementGroup>* pgs);
    /**
     * List the inconsistent objects found in a given PG by last scrub
     *
     * @param pg the placement group returned by @c pg_list()
     * @param start_after the first returned @c objects
     * @param max_return the max number of the returned @c objects
     * @param c what to do when the operation is complete and safe
     * @param objects [out] the objects where inconsistencies are found
     * @param interval [in,out] an epoch indicating current interval
     * @returns if a non-zero @c interval is specified, will return -EAGAIN i
     *          the current interval begin epoch is different.
     */
    int get_inconsistent_objects(const PlacementGroup& pg,
                                 const object_id_t &start_after,
                                 unsigned max_return,
                                 AioCompletion *c,
                                 std::vector<inconsistent_obj_t>* objects,
                                 uint32_t* interval);
    /**
     * List the inconsistent snapsets found in a given PG by last scrub
     *
     * @param pg the placement group returned by @c pg_list()
     * @param start_after the first returned @c objects
     * @param max_return the max number of the returned @c objects
     * @param c what to do when the operation is complete and safe
     * @param snapsets [out] the objects where inconsistencies are found
     * @param interval [in,out] an epoch indicating current interval
     * @returns if a non-zero @c interval is specified, will return -EAGAIN i
     *          the current interval begin epoch is different.
     */
    int get_inconsistent_snapsets(const PlacementGroup& pg,
                                  const object_id_t &start_after,
                                  unsigned max_return,
                                  AioCompletion *c,
                                  std::vector<inconsistent_snapset_t>* snapset,
                                  uint32_t* interval);

    /// get/wait for the most recent osdmap
    // 等待客户端更新 OSD 映射，后续定位使用更新后的布局。
    int wait_for_latest_osdmap();

    // 按客户端地址加入阻止列表，期限以秒计。
    int blocklist_add(const std::string& client_address,
                      uint32_t expire_seconds);

    // 取得客户端地址信息供识别连接端点。
    std::string get_addrs() const;

    /*
     * pool aio
     *
     * It is up to the caller to release the completion handler, even if the pool_create_async()
     * and/or pool_delete_async() fails and does not send the async request
     */
    // 为池管理操作分配完成对象，即使提交失败也由调用方释放。
    static PoolAsyncCompletion *pool_async_create_completion();

   // -- aio --
    // 创建无回调的对象请求完成句柄，可用于阻塞等待或轮询。
    static AioCompletion *aio_create_completion();
    // 旧重载向同一完成记录登记两个回调，共用透传参数。
    static AioCompletion *aio_create_completion(void *cb_arg, callback_t cb_complete,
						callback_t cb_safe)
      __attribute__ ((deprecated));
    // 经 C 接口登记完成回调，再把内部句柄包装为 AioCompletion。
    static AioCompletion *aio_create_completion(void *cb_arg, callback_t cb_complete);

    friend std::ostream& operator<<(std::ostream &oss, const Rados& r);
  private:
    friend class neorados::RADOS;

    // We don't allow assignment or copying
    // 禁止隐式复制集群句柄，需要共享时通过已有上下文显式取得引用。
    Rados(const Rados& rhs);
    // 禁止赋值覆盖当前客户端的引用关系。
    const Rados& operator=(const Rados& rhs);
    // 客户端持有连接和请求调度状态，可由多个池上下文复用。
    RadosClient *client;
  };

} // namespace v14_2_0
} // namespace librados

#endif

