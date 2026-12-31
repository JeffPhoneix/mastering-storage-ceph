// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_PWL_SSD_WRITE_LOG
#define CEPH_LIBRBD_CACHE_PWL_SSD_WRITE_LOG

#include "blk/BlockDevice.h"
#include "common/AsyncOpTracker.h"
#include "common/Checksummer.h"
#include "common/environment.h"
#include "common/RWLock.h"
#include "common/WorkQueue.h"
#include "librbd/BlockGuard.h"
#include "librbd/Utils.h"
#include "librbd/cache/ImageWriteback.h"
#include "librbd/cache/Types.h"
#include "librbd/cache/pwl/AbstractWriteLog.h"
#include "librbd/cache/pwl/LogMap.h"
#include "librbd/cache/pwl/LogOperation.h"
#include "librbd/cache/pwl/Request.h"
#include "librbd/cache/pwl/ssd/Builder.h"
#include "librbd/cache/pwl/ssd/Types.h"
#include <functional>
#include <list>

namespace librbd {

struct ImageCtx;

namespace cache {
namespace pwl {
namespace ssd {

// 通用日志负责镜像范围和同步点，SSD 后端负责环形布局、设备读写及空间回收。
template <typename ImageCtxT>
class WriteLog : public AbstractWriteLog<ImageCtxT> {
public:
  // 把镜像、缓存状态、下层回写接口和插件接口接入同一个日志实例。
  WriteLog(ImageCtxT &image_ctx,
           librbd::cache::pwl::ImageCacheState<ImageCtxT>* cache_state,
           cache::ImageWritebackInterface& image_writeback,
           plugin::Api<ImageCtxT>& plugin_api);
  // 销毁本实例创建的请求工厂，设备关闭另由移除池流程负责。
  ~WriteLog();
  // 设备句柄与异步队列绑定到当前实例，禁止复制和赋值。
  WriteLog(const WriteLog&) = delete;
  WriteLog &operator=(const WriteLog&) = delete;

  // 区间由镜像起始字节和长度组成。
  typedef io::Extent Extent;
  // 请求模板面向通用日志接口，具体行为通过虚函数分派。
  using This = AbstractWriteLog<ImageCtxT>;
  // 资源分配和追加调度接收各类受范围保护的请求。
  using C_BlockIORequestT = pwl::C_BlockIORequest<This>;
  // 普通写与比较写共用这一基类接口。
  using C_WriteRequestT = pwl::C_WriteRequest<This>;
  // 重复写另有按模式建立操作的请求接口。
  using C_WriteSameRequestT = pwl::C_WriteSameRequest<This>;

  // 返回是否已计入预算，失败的申请可由延迟队列重试。
  bool alloc_resources(C_BlockIORequestT *req) override;
  // 将请求内各段转交追加队列，SSD 不单独执行提前刷数据步骤。
  void setup_schedule_append(
      pwl::GenericLogOperationsVector &ops, bool do_early_flush,
      C_BlockIORequestT *req) override;
  // 把用户完成通知投递到镜像工作队列。
  void complete_user_request(Context *&user_req, int r) override;

protected:
  // 主锁协调日志队列、空间记账与后台任务状态。
  using AbstractWriteLog<ImageCtxT>::m_lock;
  // 按追加顺序保留尚未回收的条目，同一控制块的条目连续排列。
  using AbstractWriteLog<ImageCtxT>::m_log_entries;
  // 通过镜像上下文取得操作队列和设备所需的集群上下文。
  using AbstractWriteLog<ImageCtxT>::m_image_ctx;
  // 维护池是否存在、是否有脏数据及是否为空三个独立状态。
  using AbstractWriteLog<ImageCtxT>::m_cache_state;
  // 数据环下一次追加的设备字节偏移。
  using AbstractWriteLog<ImageCtxT>::m_first_free_entry;
  // 最老有效控制块的设备字节偏移，与空闲位置相等表示空环。
  using AbstractWriteLog<ImageCtxT>::m_first_valid_entry;
  // 已占用或预留的字节数，包含对齐和控制块开销。
  using AbstractWriteLog<ImageCtxT>::m_bytes_allocated;

  // 持主锁创建或恢复池，失败时直接完成回调并返回假。
  bool initialize_pool(Context *on_finish,
                       pwl::DeferredContexts &later) override;
  // 按空间压力回收旧记录，并推动待分配写和脏条目回写。
  void process_work() override;
  // 工作线程尝试取得一批待追加操作，未取到时自行结束计数。
  void append_scheduled_ops(void) override;
  // 按队列顺序接管操作，允许同步点不带用户请求。
  void schedule_append_ops(pwl::GenericLogOperations &ops, C_BlockIORequestT *req) override;
  // 关闭设备，只有缓存干净时才尝试删除文件。
  void remove_pool_file() override;
  // 释放写条目的内存缓存，保留盘上定位信息。
  void release_ram(std::shared_ptr<GenericLogEntry> log_entry) override;

private:
 // 将一批设备操作的 IOContext 与唯一的上层完成动作绑定。
 class AioTransContext {
   public:
     // 接收这批设备操作的汇总结果。
     Context *on_finish;
     // 多个分段共享此上下文，设备通过私有指针找回包装对象。
     ::IOContext ioc;
     // 以当前对象作为设备回调参数，存活到整批完成。
     explicit AioTransContext(CephContext* cct, Context *cb)
       : on_finish(cb), ioc(cct, this) {}

     // 完成通知发出后随包装对象销毁设备上下文。
     ~AioTransContext(){}

     // 将设备结果交给下一阶段，再释放本次提交的包装对象。
     void aio_finish() {
       on_finish->complete(ioc.get_return_value());
       delete this;
     }
 }; //class AioTransContext

 // 每个根快照都带有自己的后续动作，合并设备写时仍须逐一通知。
 struct WriteLogPoolRootUpdate {
    // 保存排队时的完整根，后续追加不会改写该副本。
    std::shared_ptr<pwl::WriteLogPoolRoot> root;
    // 追加或回收流程等到根写回后才执行的回调。
    Context *ctx;
    // 将当前快照和对应的完成动作一起交给更新队列。
    WriteLogPoolRootUpdate(std::shared_ptr<pwl::WriteLogPoolRoot> r,
                           Context* c)
      : root(r), ctx(c) {}
  };

  // 按入队顺序保存同批需要完成的更新。
  using WriteLogPoolRootUpdateList = std::list<std::shared_ptr<WriteLogPoolRootUpdate>>;
  // 主锁保护尚未交给设备的根更新列表。
  WriteLogPoolRootUpdateList m_poolroot_to_update; /* pool root list to update to SSD */
  // 标记已有一批根写在途，阻止并发覆盖设备首块。
  bool m_updating_pool_root = false;

  // 按逻辑更新计数，多次更新可能共用一次设备提交。
  std::atomic<int> m_async_update_superblock = {0};
  // 打开池文件后用于提交日志和超级块读写的设备。
  BlockDevice *bdev = nullptr;
  // 最新的内存根，可包含排队中尚未写回设备的边界。
  pwl::WriteLogPoolRoot pool_root;
  // 派生类持有工厂，基类借它构造 SSD 条目与请求。
  Builder<This> *m_builderobj;

  // 在初始化基类时创建工厂并保存所有权。
  Builder<This>* create_builder();
  // 打开块设备并校验容量，失败返回负错误码。
  int create_and_open_bdev();
  // 沿有效区扫描控制块，重建同步点、读映射和脏队列。
  void load_existing_entries(pwl::DeferredContexts &later);
  // 恢复时逐条统计有效载荷，物理空间由环形边界单独计算。
  void inc_allocated_cached_bytes(
      std::shared_ptr<pwl::GenericLogEntry> log_entry) override;
  // 为命中段保留输出顺序，无内存数据时登记对应的设备读目标。
  void collect_read_extents(
      uint64_t read_buffer_offset, LogMapEntry<GenericWriteLogEntry> map_entry,
      std::vector<std::shared_ptr<GenericWriteLogEntry>> &log_entries_to_read,
      std::vector<bufferlist*> &bls_to_read, uint64_t entry_hit_length,
      Extent hit_extent, pwl::C_ReadRequest *read_ctx) override;
  // 等待所有 SSD 命中段就绪后交回通用层处理缺失段。
  void complete_read(
      std::vector<std::shared_ptr<GenericWriteLogEntry>> &log_entries_to_read,
      std::vector<bufferlist*> &bls_to_read, Context *ctx) override;
  // 登记在途任务并异步唤起追加线程。
  void enlist_op_appender();
  // 以完整控制块为单位回收队首，返回是否已安排推进有效边界。
  bool retire_entries(const unsigned long int frees_per_tx);
  // 判断待追加列表中是否有要求推进日志的同步点。
  bool has_sync_point_logs(GenericLogOperations &ops);
  // 串联批量日志写、根更新和操作完成通知。
  void append_op_log_entries(GenericLogOperations &ops);
  // 在内存日志队尾登记本批条目并维护非空状态。
  void alloc_op_log_entries(GenericLogOperations &ops);
  // 根据失效标志和条目类型选择直接收尾、丢弃或取数回写。
  void construct_flush_entries(pwl::GenericLogEntries entires_to_flush,
				DeferredContexts &post_unlock,
				bool has_write_entry) override;
  // 将操作分组提交，并通过输出指针返回新的空闲位置。
  void append_ops(GenericLogOperations &ops, Context *ctx,
                  uint64_t* new_first_free_entry);
  // 排布一个控制块及其数据，推进设备字节游标但不单独提交。
  void write_log_entries(GenericLogEntriesVector log_entries,
                         AioTransContext *aio, uint64_t *pos);
  // 把根快照和回调加入待更新队列，调用方须持有主锁。
  void schedule_update_root(std::shared_ptr<WriteLogPoolRoot> root,
                            Context *ctx);
  // 将根更新任务交给日志工作队列。
  void enlist_op_update_root();
  // 取走当前待写批次，仅写最后的根并通知整批等待者。
  void update_root_scheduled_ops();
  // 新建池时同步写入首个超级块并返回设备结果。
  int update_pool_root_sync(std::shared_ptr<pwl::WriteLogPoolRoot> root);
  // 运行期间异步提交一份完整的根快照。
  void update_pool_root(std::shared_ptr<WriteLogPoolRoot> root,
                                          AioTransContext *aio);
  // 用一个条目和一个目标列表适配批量读接口。
  void aio_read_data_block(std::shared_ptr<GenericWriteLogEntry> log_entry,
                           bufferlist *bl, Context *ctx);
  // 按相同下标配对条目与缓冲区，完成时去掉设备对齐填充。
  void aio_read_data_blocks(std::vector<std::shared_ptr<GenericWriteLogEntry>> &log_entries,
                            std::vector<bufferlist *> &bls, Context *ctx);
  // 块设备回调的第二个私有参数对应本次提交的包装对象。
  static void aio_cache_cb(void *priv, void *priv2) {
    AioTransContext *c = static_cast<AioTransContext*>(priv2);
    // 转交汇总结果后对象会自行释放。
    c->aio_finish();
  }
};//class WriteLog

} // namespace ssd
} // namespace pwl
} // namespace cache
} // namespace librbd

// 镜像上下文对应的模板实例由实现文件统一提供。
extern template class librbd::cache::pwl::ssd::WriteLog<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CACHE_PWL_SSD_WRITE_LOG
