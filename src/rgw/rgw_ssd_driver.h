// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <aio.h>
#include "rgw_common.h"
#include "rgw_cache_driver.h"

// 环接口只需前置声明，实际队列由实现文件中的线程局部状态持有。
// 直接读写以 4096 字节对齐，向上取整的位掩码要求对齐量为二的幂。
#if defined(HAVE_LIBURING)
// Forward decls only; <liburing.h> stays in rgw_ssd_driver.cc. Bundled
// liburing includes are only available to targets that link uring::uring
// (rgw_common), not rgw_common_standalone which also includes this header.
struct io_uring;
struct io_uring_cqe;

namespace rgw { namespace cache {

// Alignment for O_DIRECT I/O (typically 512 or 4096 bytes for modern devices)
constexpr size_t IO_BUFFER_ALIGNMENT = 4096;

// Round up size to alignment boundary
inline size_t iouring_align_size(size_t size, size_t alignment = IO_BUFFER_ALIGNMENT) {
  return (size + alignment - 1) & ~(alignment - 1);
}

} } // namespace rgw::cache
#endif // HAVE_LIBURING

namespace rgw { namespace cache {

// 将 D4N 缓存键映射为本地文件，元数据保存在扩展属性中。
class SSDDriver : public CacheDriver {
public:
  // 复制分区配置，管理调用跳过启动时建目录和淘汰。
  SSDDriver(Partition& partition_info, bool admin) : partition_info(partition_info), admin(admin) {}
  // 环由提交线程持有，销毁驱动前须结束仍引用驱动的操作。
  virtual ~SSDDriver() {}

  // 准备缓存根目录并选择可用的异步后端。
  virtual int initialize(const DoutPrefixProvider* dpp) override;
  // 等待写回调完成，存在协程时让出执行权，否则阻塞等待。
  virtual int put(const DoutPrefixProvider* dpp, const std::string& key, const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, optional_yield y) override;
  // 从文件字节偏移读足指定长度后再取属性。
  virtual int get(const DoutPrefixProvider* dpp, const std::string& key, off_t offset, uint64_t len, bufferlist& bl, rgw::sal::Attrs& attrs, optional_yield y) override;
  // 按费用申请读额度，返回当时已完成的一批结果。
  virtual rgw::AioResultList get_async (const DoutPrefixProvider* dpp, optional_yield y, rgw::Aio* aio, const std::string& key, off_t ofs, uint64_t len, uint64_t cost, uint64_t id) override;
  // 用请求编号关联异步写结果，提交和完成可分属不同批次。
  virtual rgw::AioResultList put_async(const DoutPrefixProvider* dpp, optional_yield y, rgw::Aio* aio, const std::string& key, const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, uint64_t cost, uint64_t id) override;
  // 直接追加文件内容，不经过临时文件替换。
  virtual int append_data(const DoutPrefixProvider* dpp, const::std::string& key, const bufferlist& bl_data, optional_yield y) override;
  // 删除指定版本或范围文件并尝试清理空目录。
  virtual int delete_data(const DoutPrefixProvider* dpp, const::std::string& key, optional_yield y) override;
  // 将旧键对应的文件移动到新键路径。
  virtual int rename(const DoutPrefixProvider* dpp, const::std::string& oldKey, const::std::string& newKey, optional_yield y) override;
  // 枚举并收集名称中含网关属性前缀的项。
  virtual int get_attrs(const DoutPrefixProvider* dpp, const std::string& key, rgw::sal::Attrs& attrs, optional_yield y) override;
  // 对非空值逐项创建或覆盖，失败不回滚前面各项。
  virtual int set_attrs(const DoutPrefixProvider* dpp, const std::string& key, const rgw::sal::Attrs& attrs, optional_yield y) override;
  // 先替换已有属性，仅在属性不存在时尝试创建。
  virtual int update_attrs(const DoutPrefixProvider* dpp, const std::string& key, const rgw::sal::Attrs& attrs, optional_yield y) override;
  // 只用输入映射的键决定要删除的属性。
  virtual int delete_attrs(const DoutPrefixProvider* dpp, const std::string& key, rgw::sal::Attrs& del_attrs, optional_yield y) override;
  // 读取单个二进制属性，失败清空输出并返回正的系统错误号。
  virtual int get_attr(const DoutPrefixProvider* dpp, const std::string& key, const std::string& attr_name, std::string& attr_val, optional_yield y) override;
  // 允许以分区内完整文件路径为临时文件设置属性。
  virtual int set_attr(const DoutPrefixProvider* dpp, const std::string& key, const std::string& attr_name, const std::string& attr_val, optional_yield y) override;
  // 删除一个属性并返回系统调用的失败值。
  int delete_attr(const DoutPrefixProvider* dpp, const std::string& key, const std::string& attr_name);

  /* Partition */
  // 返回分区副本，调用方修改副本不会改变根路径。
  virtual Partition get_current_partition_info(const DoutPrefixProvider* dpp) override { return partition_info; }
  // 实时查询可用字节并扣除分区预留量，最低为零。
  virtual uint64_t get_free_space(const DoutPrefixProvider* dpp, optional_yield y) override;
  // 记录文件系统报告的原始可用字节数。
  void set_free_space(const DoutPrefixProvider* dpp, uint64_t free_space);

  // 启动恢复时分别回调对象和块信息，启用启动淘汰时跳过。
  virtual int restore_blocks_objects(const DoutPrefixProvider* dpp, ObjectDataCallback obj_func, BlockDataCallback block_func) override;

private:
  // 保存根目录和预留容量，初始化会在路径末尾补斜线。
  Partition partition_info;
  // 最近一次记录的可用字节快照，实时查询不读取此字段。
  uint64_t free_space;
  // 预留上下文指针，当前实现经调用方提供者读取配置。
  CephContext* cct;
  // 串行化显式空间更新和追加后的刷新，未覆盖所有快照写入。
  std::mutex cache_lock;
  // 管理调用不执行普通网关的启动目录维护。
  bool admin;

  // io backend selection - true = io_uring, false = libaio
  // 默认走传统异步接口，探测成功后才启用环。
  bool use_io_uring = false;

// 队列深度以条目计，线程首次提交时可通过输出指针借用本线程的环。
#if defined(HAVE_LIBURING)
  int64_t IoUringQueueDepth;  // set from ceph.conf in SSDDriver::initialize()

  int init_per_thread_uring(const DoutPrefixProvider* dpp, struct io_uring** ring_out) const;
#endif

  // 两种后端共用的读完成适配器，把结果归还给限流器。
  struct libaio_read_handler {
    // 借用发起操作的限流器，直至结果归还。
    rgw::Aio* throttle = nullptr;
    // 引用本次申请关联的结果槽。
    rgw::AioResult& r;
    // read callback
    // 完成时将错误值和数据一起交还。
    void operator()(boost::system::error_code ec, bufferlist bl) const {
      // 把系统错误值取反为结果码。
      r.result = -ec.value();
      // 转移缓冲所有权后才能通知消费者。
      r.data = std::move(bl);
      // 归还后不再访问结果槽。
      throttle->put(r);
    }
  };

  // 写完成只向限流器交付状态。
  struct libaio_write_handler {
    // 指向分配本次写额度的限流器。
    rgw::Aio* throttle = nullptr;
    // 结果引用由限流器保持到归还时。
    rgw::AioResult& r;
    // write callback
    // 适配后端的单参数完成通知。
    void operator()(boost::system::error_code ec) const {
      r.result = -ec.value();
      // 结果码写好后释放本次占用的额度。
      throttle->put(r);
    }
  };

// 环读请求借用调用上下文，持有描述符、对齐缓冲和待返回的数据。
// 原始偏移与长度按字节保存，实际采用直接读取时才裁掉对齐前缀。
// 读准备函数填提交项，完成处理按实读范围复制数据，再投递错误码和结果。
// 环写请求分别保存正式名和临时名，描述符与数据缓冲由失败或完成路径释放。
// 原长用于截尾，提交长度包含补零，直接写标志决定是否截尾。
// 写回调借用驱动和请求上下文，将保存的属性写到临时文件后才尝试改名。
// 两类工厂把处理器绑定到执行器，完成队列回调从裸指针接回唯一所有权。
// 写请求初始没有有效描述符或缓冲，默认析构不代替显式清理。
#if defined(HAVE_LIBURING)

  // async read operation using io_uring
  struct IoUringAsyncReadOp {
    const DoutPrefixProvider* dpp = nullptr;
    bufferlist result;
    int fd = -1;
    off_t offset = 0;       // original requested offset
    size_t length = 0;      // original requested length
    void* buffer = nullptr;
    bool direct_io = false;  // whether O_DIRECT was used (needs result trimming)
    using Signature = void(boost::system::error_code, bufferlist);
    using Completion = ceph::async::Completion<Signature, IoUringAsyncReadOp>;

    int prepare_io_uring_read_op(const DoutPrefixProvider *dpp, const std::string& file_path, off_t read_ofs, size_t read_len, void* sqe_user_data, struct io_uring* ring);
    static void io_uring_read_completion(struct io_uring_cqe* cqe, IoUringAsyncReadOp* op);
    // CQE reaper callback: processes CQE and dispatches the async completion
    static void handle_cqe(struct io_uring_cqe* cqe, void* arg);

    template <typename Executor1, typename CompletionHandler>
    static auto create(const Executor1& ex1, CompletionHandler&& handler);
  };

  // async write operation using io_uring
  class IoUringAsyncWriteRequest {
  public:
    const DoutPrefixProvider* dpp;
    std::string file_path;
    std::string temp_file_path;
    void* data;
    int fd;
    size_t length;          // original (unaligned) data length
    size_t submitted_len = 0; // bytes submitted to io_uring (may be aligned)
    bool direct_io = false; // whether O_DIRECT was used (needs ftruncate)
    SSDDriver *priv_data;
    rgw::sal::Attrs attrs;

    using Signature = void(boost::system::error_code);
    using Completion = ceph::async::Completion<Signature, IoUringAsyncWriteRequest>;

    int prepare_io_uring_write_op(const DoutPrefixProvider *dpp, bufferlist& bl, unsigned int len, std::string file_path, void* sqe_user_data, struct io_uring* ring);
    // Returns 0 on success, negative errno on failure. Must not publish on short write.
    static int io_uring_write_completion(struct io_uring_cqe* cqe, IoUringAsyncWriteRequest* op);
    // CQE reaper callback: processes CQE and dispatches the async completion
    static void handle_cqe(struct io_uring_cqe* cqe, void* arg);

    template <typename Executor1, typename CompletionHandler>
    static auto create(const Executor1& ex1, CompletionHandler&& handler);

    IoUringAsyncWriteRequest() : dpp(nullptr), data(nullptr), fd(-1), length(0), priv_data(nullptr) {}
    ~IoUringAsyncWriteRequest() = default;
  };
#endif // HAVE_LIBURING

  // unique_ptr with custom deleter for struct aiocb
  // 用控制块的删除器集中回收文件描述符和结构体。
  struct libaio_aiocb_deleter {
    // 控制块不拥有数据缓冲，读写路径各自维护数据寿命。
    void operator()(struct aiocb* c) {
      // 此处只关闭正数描述符，零不会进入关闭分支。
      if(c->aio_fildes > 0) {
	      TEMP_FAILURE_RETRY(::close(c->aio_fildes));
      }
      // 清除借用的缓冲地址后释放控制块。
      c->aio_buf = nullptr;
      delete c;
    }
  };

  // 控制块随请求状态移动，最终由唯一持有者触发清理。
  using unique_aio_cb_ptr = std::unique_ptr<struct aiocb, libaio_aiocb_deleter>;

  // 传统异步读把结果内存直接借给系统填充。
  struct LibaioAsyncReadOp {
    // 在回调移走之前持有目标缓冲。
    bufferlist result;
    // 维持异步控制块和文件描述符的寿命。
    unique_aio_cb_ptr aio_cb;
    // 读通知同时返回错误状态和缓冲。
    using Signature = void(boost::system::error_code, bufferlist);
    // 将读状态与最终处理器放在同一个完成对象内。
    using Completion = ceph::async::Completion<Signature, LibaioAsyncReadOp>;

    // 绑定字节范围及回调参数，返回零才可发起读。
    int prepare_libaio_read_op(const DoutPrefixProvider *dpp, const std::string& file_path, off_t read_ofs, off_t read_len, void* arg);
    // 从线程通知中取回完成对象并转交读结果。
    static void libaio_cb_aio_dispatch(sigval sigval);

    // 由调用者指定恢复处理器使用的执行器。
    template <typename Executor1, typename CompletionHandler>
    static auto create(const Executor1& ex1, CompletionHandler&& handler);
  };

  // 传统异步写持有从准备到改名所需的状态。
  struct LibaioAsyncWriteRequest {
    // 完成阶段仍需借用的请求上下文。
    const DoutPrefixProvider* dpp;
    // 成功发布后供读取的正式路径。
    std::string file_path;
    // 写入和设置属性期间使用的独立文件名。
    std::string temp_file_path;
    // 单独分配的输入副本，提交失败或写回调中释放。
    void *data;
    // 打开临时文件所得描述符，交给控制块管理。
    int fd;
    // 线程通知所需的控制块由请求独占。
    unique_aio_cb_ptr cb;
    // 回调借用驱动设置属性并刷新空间。
    SSDDriver *priv_data;
    // 保存到完成阶段的属性副本。
    rgw::sal::Attrs attrs;

    // 写通知只返回错误状态。
    using Signature = void(boost::system::error_code);
    // 将写请求及其处理器关联到同一个完成对象。
    using Completion = ceph::async::Completion<Signature, LibaioAsyncWriteRequest>;

    // 准备临时文件与数据副本，由外层另行注册通知。
    int prepare_libaio_write_op(const DoutPrefixProvider *dpp, bufferlist& bl, unsigned int len, std::string file_path);
    // 回调检查异步状态后尝试设置属性和发布文件。
    static void libaio_write_cb(sigval sigval);

    // 在提交前创建携带用户状态的写完成对象。
    template <typename Executor1, typename CompletionHandler>
    static auto create(const Executor1& ex1, CompletionHandler&& handler);
  };

// 环读接口接收原始字节范围，环写接口同时携带待发布属性，两者都沿用传入的完成令牌。
#if defined(HAVE_LIBURING)
  // io_uring async operations
  template <typename Executor, typename CompletionToken>
  auto get_async_uring(const DoutPrefixProvider *dpp, const Executor& ex, const std::string& key,
                 off_t read_ofs, off_t read_len, CompletionToken&& token);

  template <typename Executor, typename CompletionToken>
  void put_async_uring(const DoutPrefixProvider *dpp, const Executor& ex, const std::string& key,
                 const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, CompletionToken&& token);
#endif

  // libaio async operations
  // 传统异步读以空缓冲报告准备或提交失败。
  template <typename Executor, typename CompletionToken>
  auto get_async_libaio(const DoutPrefixProvider *dpp, const Executor& ex, const std::string& key,
                 off_t read_ofs, off_t read_len, CompletionToken&& token);

  // 传统异步写先生成独立临时路径，再提交数据副本。
  template <typename Executor, typename CompletionToken>
  void put_async_libaio(const DoutPrefixProvider *dpp, const Executor& ex, const std::string& key,
                 const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, CompletionToken&& token);

  // Dispatch to appropriate backend based on use_io_uring flag
  // 按初始化选择转发读取参数和完成令牌。
  template <typename Executor, typename CompletionToken>
  auto get_async(const DoutPrefixProvider *dpp, const Executor& ex, const std::string& key,
                 off_t read_ofs, off_t read_len, CompletionToken&& token);

  // 将一次写入交给一个后端，避免重复提交。
  template <typename Executor, typename CompletionToken>
  void put_async(const DoutPrefixProvider *dpp, const Executor& ex, const std::string& key,
                 const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, CompletionToken&& token);

  // 封装读操作，待限流器提供结果槽后再发起。
  rgw::Aio::OpFunc ssd_cache_read_op(const DoutPrefixProvider *dpp, optional_yield y, rgw::cache::CacheDriver* cache_driver,
                                     off_t read_ofs, off_t read_len, const std::string& key);

  // 按值保留输入和属性，供获得写额度后使用。
  rgw::Aio::OpFunc ssd_cache_write_op(const DoutPrefixProvider *dpp, optional_yield y, rgw::cache::CacheDriver* cache_driver,
                                      const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, const std::string& key);
};

} } // namespace rgw::cache
