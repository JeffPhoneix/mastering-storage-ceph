// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "WriteLog.h"
#include "include/buffer.h"
#include "include/Context.h"
#include "include/ceph_assert.h"
#include "include/intarith.h" // for round_up_to()
#include "common/Clock.h" // for ceph_clock_now()
#include "common/deleter.h"
#include "common/dout.h"
#include "common/environment.h"
#include "common/errno.h"
#include "common/WorkQueue.h"
#include "common/Timer.h"
#include "common/perf_counters.h"
#include "librbd/ImageCtx.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/cache/pwl/ImageCacheState.h"
#include "librbd/cache/pwl/LogEntry.h"
#include <map>
#include <vector>

#undef dout_subsys
#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl::ssd::WriteLog: " \
                           << this << " " <<  __func__ << ": "

namespace librbd {
namespace cache {
namespace pwl {
namespace ssd {

using namespace std;
using namespace librbd::cache::pwl;

// 这里只检查池容量对齐及两个游标的范围和对齐，布局版本另行判断。
static bool is_valid_pool_root(const WriteLogPoolRoot& root) {
  // 两个位置都是设备字节偏移，均不得指向环形区之前的保留空间。
  return root.pool_size % MIN_WRITE_ALLOC_SSD_SIZE == 0 &&
         root.first_valid_entry >= DATA_RING_BUFFER_OFFSET &&
         root.first_valid_entry < root.pool_size &&
         root.first_valid_entry % MIN_WRITE_ALLOC_SSD_SIZE == 0 &&
         root.first_free_entry >= DATA_RING_BUFFER_OFFSET &&
         root.first_free_entry < root.pool_size &&
         root.first_free_entry % MIN_WRITE_ALLOC_SSD_SIZE == 0;
}

// 在基类构造参数求值时创建 SSD 工厂。
template <typename I>
Builder<AbstractWriteLog<I>>* WriteLog<I>::create_builder() {
  // 保存同一个工厂指针供析构释放，基类通过返回值使用它。
  m_builderobj = new Builder<This>();
  return m_builderobj;
}

// 由缓存初始化流程选中 SSD 模式后，向通用日志注入具体工厂。
template <typename I>
WriteLog<I>::WriteLog(
    I &image_ctx, librbd::cache::pwl::ImageCacheState<I>* cache_state,
    cache::ImageWritebackInterface& image_writeback,
    plugin::Api<I>& plugin_api)
  : AbstractWriteLog<I>(image_ctx, cache_state, create_builder(),
                        image_writeback, plugin_api)
{
}

// 设备关闭走独立路径，此处只回收派生类创建的工厂。
template <typename I>
WriteLog<I>::~WriteLog() {
  delete m_builderobj;
}

// 通用读路径已经分离缺失和丢弃范围，这里只接收普通写或重复写命中。
template <typename I>
void WriteLog<I>::collect_read_extents(
    uint64_t read_buffer_offset, LogMapEntry<GenericWriteLogEntry> map_entry,
    std::vector<std::shared_ptr<GenericWriteLogEntry>> &log_entries_to_read,
    std::vector<bufferlist*> &bls_to_read,
    uint64_t entry_hit_length, Extent hit_extent,
    pwl::C_ReadRequest *read_ctx) {
  // Make a bl for this hit extent. This will add references to the
  // write_entry->cache_bl */
  ldout(m_image_ctx.cct, 5) << dendl;
  // 从映射取回原写条目，映射本身可能只覆盖其中一部分。
  auto write_entry = std::static_pointer_cast<WriteLogEntry>(map_entry.log_entry);
  buffer::list hit_bl;
  // 在条目锁内复制数据引用，与追加完成时的缓存清空互斥。
  write_entry->copy_cache_bl(&hit_bl);
  // 记录模式标志，完成时才能按周期计算读取起点。
  bool writesame = write_entry->is_writesame_entry();
  // 保留完整数据和条目内字节偏移，实际命中长度已在 hit_extent 中。
  auto hit_extent_buf = std::make_shared<ImageExtentBuf>(
      hit_extent, hit_bl, true, read_buffer_offset, writesame);
  // 先固定片段在输出中的位置，设备完成时只填充它的缓冲区。
  read_ctx->read_extents.push_back(hit_extent_buf);

  // 映射命中但内存副本已释放，仍应从 SSD 取数。
  if (!hit_bl.length()) {
    ldout(m_image_ctx.cct, 5) << "didn't hit RAM" << dendl;
    // 目标列表属于读上下文持有的片段，不能指向局部 hit_bl。
    auto read_extent = read_ctx->read_extents.back();
    // 调用方持读者共享锁，此时增加读计数可阻止回收复用数据块。
    write_entry->inc_bl_refs();
    // 两个向量按相同下标分别保存条目和待填列表地址。
    log_entries_to_read.push_back(std::move(write_entry));
    bls_to_read.push_back(&read_extent->m_bl);
  }
}

// 将缓存命中阶段和通用层的缺失读阶段串接起来。
template <typename I>
void WriteLog<I>::complete_read(
    std::vector<std::shared_ptr<GenericWriteLogEntry>> &log_entries_to_read,
    std::vector<bufferlist*> &bls_to_read,
    Context *ctx) {
  // 仅有需要补读的日志条目时才提交设备请求。
  if (!log_entries_to_read.empty()) {
    // 批读回调去掉对齐填充并释放读计数后再通知通用层。
    aio_read_data_blocks(log_entries_to_read, bls_to_read, ctx);
  } else {
    // 无须访问 SSD 时直接继续，仍可能有镜像缺失段要读。
    ctx->complete(0);
  }
}

// 把池文件作为块设备打开，确认实际容量能支撑配置的环形布局。
template <typename I>
int WriteLog<I>::create_and_open_bdev() {
  CephContext *cct = m_image_ctx.cct;

  // 注册统一完成入口，各批读写另用 IOContext 传递回调对象。
  bdev = BlockDevice::create(cct, this->m_log_pool_name, aio_cache_cb,
                             nullptr, nullptr, nullptr);
  // 使用缓存池路径打开刚创建的设备实例。
  int r = bdev->open(this->m_log_pool_name);
  // 尚未成功打开时仅删除实例并透传设备错误。
  if (r < 0) {
    lderr(cct) << "failed to open bdev" << dendl;
    delete bdev;
    return r;
  }

  // 配置的字节容量必须能划分为完整分配块。
  ceph_assert(this->m_log_pool_size % MIN_WRITE_ALLOC_SSD_SIZE == 0);
  // 容量不一致会使环尾计算失效，关闭已打开的设备并报参数错误。
  if (bdev->get_size() != this->m_log_pool_size) {
    lderr(cct) << "size mismatch: bdev size " << bdev->get_size()
               << " (block size " << bdev->get_block_size()
               << ") != pool size " << this->m_log_pool_size << dendl;
    bdev->close();
    delete bdev;
    return -EINVAL;
  }

  return 0;
}

// 初始化成功由调用方继续推进，失败分支在此消费完成通知。
template <typename I>
bool WriteLog<I>::initialize_pool(Context *on_finish,
                                  pwl::DeferredContexts &later) {
  int r;
  CephContext *cct = m_image_ctx.cct;

  // 调用方持有主锁，恢复结束前不能并发修改日志边界和缓存状态。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  // 存在性检查未通过就尝试建池，检查失败本身未区分具体原因。
  if (access(this->m_log_pool_name.c_str(), F_OK) != 0) {
    // 以读写方式打开，允许创建尚不存在的池文件。
    int fd = ::open(this->m_log_pool_name.c_str(), O_RDWR|O_CREAT, 0644);
    bool succeed = true;
    // 取得描述符后才调整文件长度，使设备看到配置的字节容量。
    if (fd >= 0) {
      if (truncate(this->m_log_pool_name.c_str(),
                   this->m_log_pool_size) != 0) {
        // 调整失败仍须关闭描述符，再统一报告建池失败。
        succeed = false;
      }
      ::close(fd);
    } else {
      // 打开失败时没有描述符可关闭。
      succeed = false;
    }
    // 建池失败时将缓存标记为不存在、无脏数据且为空。
    if (!succeed) {
      m_cache_state->present = false;
      m_cache_state->clean = true;
      m_cache_state->empty = true;
      /* TODO: filter/replace errnos that are meaningless to the caller */
      // 用此时的系统错误码结束初始化，返回假阻止上层继续。
      on_finish->complete(-errno);
      return false;
    }

    // 文件定长后重新经块设备接口打开并核对容量。
    r = create_and_open_bdev();
    // 设备助手已释放失败实例，这里只将错误交给初始化回调。
    if (r < 0) {
      on_finish->complete(r);
      return false;
    }
    // 新池尚无条目，也没有等待回写的数据。
    m_cache_state->present = true;
    m_cache_state->clean = true;
    m_cache_state->empty = true;
    /* new pool, calculate and store metadata */

    /* Keep ring buffer at least MIN_WRITE_ALLOC_SSD_SIZE bytes free.
     * In this way, when all ring buffer spaces are allocated,
     * m_first_free_entry and m_first_valid_entry will not be equal.
     * Equal only means the cache is empty. */
    // 可分配上限扣除环前保留区和用于区分满环、空环的一个块。
    this->m_bytes_allocated_cap = this->m_log_pool_size -
        DATA_RING_BUFFER_OFFSET - MIN_WRITE_ALLOC_SSD_SIZE;
    /* Log ring empty */
    // 首个控制块从环起点开始，两个游标重合表示空。
    m_first_free_entry = DATA_RING_BUFFER_OFFSET;
    m_first_valid_entry = DATA_RING_BUFFER_OFFSET;

    // 构造独立根快照，记录恢复所需的布局版本和池容量。
    auto new_root = std::make_shared<WriteLogPoolRoot>(pool_root);
    new_root->layout_version = SSD_LAYOUT_VERSION;
    new_root->pool_size = this->m_log_pool_size;
    // 记录已刷回代次，重开时据此判断哪些写仍为脏数据。
    new_root->flushed_sync_gen = this->m_flushed_sync_gen;
    // 设备分配粒度以字节保存，供重开时校验。
    new_root->block_size = MIN_WRITE_ALLOC_SSD_SIZE;
    // 保存空环的两端，初始条目数为零。
    new_root->first_free_entry = m_first_free_entry;
    new_root->first_valid_entry = m_first_valid_entry;
    new_root->num_log_entries = 0;
    // 同步内存根，后续追加和回收均从它复制快照。
    pool_root = *new_root;

    // 同步写首块，确认初始根写入结果后才允许初始化成功。
    r = update_pool_root_sync(new_root);
    // 首块写失败需关闭并销毁已打开的设备，原结果交回调用方。
    if (r != 0) {
      lderr(cct) << "failed to initialize pool ("
                 << this->m_log_pool_name << ")" << dendl;
      bdev->close();
      delete bdev;
      on_finish->complete(r);
      return false;
    }
  } else {
    // 已有文件路径要求镜像缓存状态也记录了池的存在。
    ceph_assert(m_cache_state->present);
    // 重开时先核对设备容量，再信任盘上元数据。
    r = create_and_open_bdev();
    // 打开失败直接回传，不能继续读取超级块。
    if (r < 0) {
      on_finish->complete(r);
      return false;
    }

    bufferlist bl;
    SuperBlock superblock;
    ::IOContext ioctx(cct, nullptr);
    // 从设备零偏移同步读取一个分配块，数据环另有起点。
    r = bdev->read(0, MIN_WRITE_ALLOC_SSD_SIZE, &bl, &ioctx, false);
    // 读失败与下方布局不兼容共用关闭路径。
    if (r < 0) {
      lderr(cct) << "read ssd cache superblock failed " << dendl;
      goto err_close_bdev;
    }
    auto p = bl.cbegin();
    // 按超级块封装解码，再从根记录中提取恢复边界。
    decode(superblock, p);
    pool_root = superblock.root;
    ldout(cct, 1) << "Decoded root: pool_size=" << pool_root.pool_size
                  << " first_valid_entry=" << pool_root.first_valid_entry
                  << " first_free_entry=" << pool_root.first_free_entry
                  << " flushed_sync_gen=" << pool_root.flushed_sync_gen
                  << dendl;
    // 游标越界或未对齐触发断言，不经过下方的错误返回。
    ceph_assert(is_valid_pool_root(pool_root));
    // 布局版本不匹配时停止恢复，避免按当前格式解释旧记录。
    if (pool_root.layout_version != SSD_LAYOUT_VERSION) {
      lderr(cct) << "pool layout version is "
                 << pool_root.layout_version
                 << " expected " << SSD_LAYOUT_VERSION
                 << dendl;
      goto err_close_bdev;
    }
    // 块大小不同会改变控制块跨度和数据对齐，不能继续扫描。
    if (pool_root.block_size != MIN_WRITE_ALLOC_SSD_SIZE) {
      lderr(cct) << "pool block size is " << pool_root.block_size
                 << " expected " << MIN_WRITE_ALLOC_SSD_SIZE
                 << dendl;
      goto err_close_bdev;
    }

    // 用盘上容量和已刷回代次恢复运行时状态。
    this->m_log_pool_size = pool_root.pool_size;
    this->m_flushed_sync_gen = pool_root.flushed_sync_gen;
    // 以最老有效控制块为起点，首个空闲位置为扫描终点。
    this->m_first_valid_entry = pool_root.first_valid_entry;
    this->m_first_free_entry = pool_root.first_free_entry;
    // 恢复后仍须保留一个不可分配的块来区分空环。
    this->m_bytes_allocated_cap = this->m_log_pool_size -
                                  DATA_RING_BUFFER_OFFSET -
                                  MIN_WRITE_ALLOC_SSD_SIZE;

    // 先重建条目和同步点，再分别检查脏队列与全部日志。
    load_existing_entries(later);
    // 已刷回但未回收的条目可以让缓存干净却非空。
    m_cache_state->clean = this->m_dirty_log_entries.empty();
    m_cache_state->empty = m_log_entries.empty();
  }
  // 成功路径不在这里调用 on_finish。
  return true;

// 已有池的首块读取或兼容性检查失败时统一关闭设备并返回参数错误。
err_close_bdev:
  bdev->close();
  delete bdev;
  on_finish->complete(-EINVAL);
  return false;
}

// 停用缓存时先释放设备，是否保留池文件取决于脏数据状态。
template <typename I>
void WriteLog<I>::remove_pool_file() {
  // 调用方应已完成设备初始化，此处关闭后清空句柄。
  ceph_assert(bdev);
  bdev->close();
  delete bdev;
  bdev = nullptr;
  ldout(m_image_ctx.cct, 5) << "block device is closed" << dendl;

  // 删除条件是干净，即使尚有可回收的干净条目也允许删除。
  if (m_cache_state->clean) {
    ldout(m_image_ctx.cct, 5) << "Removing empty pool file: "
                              << this->m_log_pool_name << dendl;
    // 删除失败只记录错误，保留文件存在标志。
    if (remove(this->m_log_pool_name.c_str()) != 0) {
      lderr(m_image_ctx.cct) << "failed to remove empty pool \""
                             << this->m_log_pool_name << "\": " << dendl;
    } else {
      // 仅在文件确实删除后清除存在标志。
      m_cache_state->present = false;
    }
  } else {
    // 有未刷回数据时保留池，供以后重新加载。
    ldout(m_image_ctx.cct, 5) << "Not removing pool file: "
                              << this->m_log_pool_name << dendl;
  }
}

// 只扫描根记录界定的有效区，先恢复条目，再按代次重建关联。
template <typename I>
void WriteLog<I>::load_existing_entries(pwl::DeferredContexts &later) {
  CephContext *cct = m_image_ctx.cct;
  // 按代次收集同步点，另记已有写入却尚未找到同步点的代次。
  std::map<uint64_t, std::shared_ptr<SyncPointLogEntry>> sync_point_entries;
  std::map<uint64_t, bool> missing_sync_points;

  // Iterate through the log_entries and append all the write_bytes
  // of each entry to fetch the pos of next 4k of log_entries. Iterate
  // through the log entries and append them to the in-memory vector
  // 从最老控制块逐组前进，空环不会发起读取。
  for (uint64_t next_log_pos = this->m_first_valid_entry;
       next_log_pos != this->m_first_free_entry; ) {
    // read the entries from SSD cache and decode
    bufferlist bl_entries;
    ::IOContext ioctx_entry(cct, nullptr);
    // 每组先同步读取一个控制块，此处未单独检查设备返回值。
    bdev->read(next_log_pos, MIN_WRITE_ALLOC_SSD_SIZE, &bl_entries,
               &ioctx_entry, false);
    std::vector<WriteLogCacheEntry> ssd_log_entries;
    auto pl = bl_entries.cbegin();
    // 解码得到本组的条目元数据，用户数据留到命中或回写时再读。
    decode(ssd_log_entries, pl);
    ldout(cct, 5) << "decoded ssd log entries" << dendl;
    // 固定本组控制块地址，扫描游标则随每条记录前进。
    uint64_t curr_log_pos = next_log_pos;
    std::shared_ptr<GenericLogEntry> log_entry = nullptr;

    // 保持盘上顺序，使后续重建的覆盖关系与追加顺序一致。
    for (auto it = ssd_log_entries.begin(); it != ssd_log_entries.end(); ++it) {
      // 通用层按类型创建条目并登记已见或缺失的同步点。
      this->update_entries(&log_entry, &*it, missing_sync_points,
                           sync_point_entries, curr_log_pos);
      // 恢复完整元数据，同组条目共享控制块的设备字节地址。
      log_entry->ram_entry = *it;
      log_entry->log_entry_index = curr_log_pos;
      // 已从有效区读出的条目标记为追加完成，是否已刷回另按代次判断。
      log_entry->completed = true;
      m_log_entries.push_back(log_entry);
      // 这里按盘上覆盖长度推进，重复写的模式长度和丢弃的零载荷可能与之不同。
      next_log_pos += round_up_to(it->write_bytes, MIN_WRITE_ALLOC_SSD_SIZE);
    }
    // along with the write_bytes, add control block size too
    // 加上本组控制块自身，才得到下一个控制块位置。
    next_log_pos += MIN_WRITE_ALLOC_SSD_SIZE;
    // 到达或跨过设备末端时跳过环前保留区。
    if (next_log_pos >= this->m_log_pool_size) {
      next_log_pos = next_log_pos % this->m_log_pool_size + DATA_RING_BUFFER_OFFSET;
    }
  }
  // 补建缺失同步点并恢复读映射和脏队列，新增同步点的追加留给延迟回调。
  this->update_sync_points(missing_sync_points, sync_point_entries, later);
  // 有效区跨环尾时合计尾段和头段，头段不含保留区。
  if (m_first_valid_entry > m_first_free_entry) {
    m_bytes_allocated = this->m_log_pool_size - m_first_valid_entry +
			  m_first_free_entry - DATA_RING_BUFFER_OFFSET;
  } else {
    // 未回绕时两游标之差即占用字节数，相等时为零。
    m_bytes_allocated = m_first_free_entry - m_first_valid_entry;
  }
}

// For SSD we don't calc m_bytes_allocated in this
// 恢复遍历只逐条累计有效数据，控制块和填充已计入环上距离。
template <typename I>
void WriteLog<I>::inc_allocated_cached_bytes(
    std::shared_ptr<pwl::GenericLogEntry> log_entry) {
  // 排除同步点和丢弃，重复写只计一份模式。
  if (log_entry->is_write_entry()) {
    this->m_bytes_cached += log_entry->write_bytes();
  }
}

// 把请求分段开销折算成日志预算，分配失败时允许稍后再申请。
template <typename I>
bool WriteLog<I>::alloc_resources(C_BlockIORequestT *req) {
  bool alloc_succeeds = true;
  uint64_t bytes_allocated = 0;
  uint64_t bytes_cached = 0;
  uint64_t bytes_dirtied = 0;
  uint64_t num_log_entries = 0;

  // Setup buffer, and get all the number of required resources
  // 请求类型决定数据占用、有效缓存量和镜像脏字节是否相同。
  req->setup_buffer_resources(&bytes_cached, &bytes_dirtied, &bytes_allocated,
                              &num_log_entries);

  // 先按每条独占一个控制块预留，实际合并后再退回多算的空间。
  bytes_allocated += num_log_entries * MIN_WRITE_ALLOC_SSD_SIZE;

  // 通用层持主锁复核上限，成功才累计分配、缓存和脏字节。
  alloc_succeeds = this->check_allocation(req, bytes_cached, bytes_dirtied,
                                          bytes_allocated);
  // 保存本次申请结果，供请求后续判断能否派发。
  req->set_allocated(alloc_succeeds);
  return alloc_succeeds;
}

// 同步点可让尚未凑满控制块的操作也开始追加。
template <typename I>
bool WriteLog<I>::has_sync_point_logs(GenericLogOperations &ops) {
  // 遍历本批操作，发现首个同步点即可返回。
  for (auto &op : ops) {
    if (op->get_log_entry()->is_sync_point()) {
      return true;
      break;
    }
  }
  // 全部为普通数据操作或列表为空时没有同步点触发条件。
  return false;
}

// 将一次尝试追加的工作登记到后台任务跟踪器。
template<typename I>
void WriteLog<I>::enlist_op_appender() {
  // 先登记再入队，关闭流程才能看到尚未开始执行的任务。
  this->m_async_append_ops++;
  this->m_async_op_tracker.start_op();
  Context *append_ctx = new LambdaContext([this](int r) {
    // 工作线程执行时才竞争本批操作的追加权。
    append_scheduled_ops();
  });
  // 队列接管上下文，实际设备提交发生在取到操作之后。
  this->m_work_queue.queue(append_ctx);
}

/*
 * Takes custody of ops. They'll all get their log entries appended,
 * and have their on_write_persist contexts completed once they and
 * all prior log entries are persisted everywhere.
 */
// 把操作按顺序交给后台追加，用户应答时机由持久化策略决定。
template<typename I>
void WriteLog<I>::schedule_append_ops(GenericLogOperations &ops, C_BlockIORequestT *req) {
  bool need_finisher = false;
  GenericLogOperationsVector appending;

  // 先保留操作引用，链表移交后仍需逐个发出追加通知。
  std::copy(std::begin(ops), std::end(ops), std::back_inserter(appending));
  {
    // 主锁把队列检查、入队和请求放行连在一起，防止另一线程提前完成请求。
    std::lock_guard locker(m_lock);

    // 取本次调度使用的策略，后续判断和提前应答共用这个值。
    bool persist_on_flush = this->get_persist_on_flush();
    // 这里检查的是拼接前的队长，且常规触发要求没有正在追加的批次。
    need_finisher = !this->m_appending &&
       ((this->m_ops_to_append.size() >= CONTROL_BLOCK_MAX_LOG_ENTRIES) ||
        !persist_on_flush);

    // Only flush logs into SSD when there is internal/external flush request
    // 常规条件不满足时仍检查新来的同步点，已有追加线程时也可能再排任务。
    if (!need_finisher) {
      need_finisher = has_sync_point_logs(ops);
    }
    // 整批接到队尾，保持重叠写的先后次序。
    this->m_ops_to_append.splice(this->m_ops_to_append.end(), ops);

    // To preserve the order of overlapping IOs, release_cell() may be
    // called only after the ops are added to m_ops_to_append.
    // As soon as m_lock is released, the appended ops can be picked up
    // by append_scheduled_ops() in another thread and req can be freed.
    // 同步点或单独调度的丢弃可以没有随附请求。
    if (req != nullptr) {
      // 延至刷盘才持久化时，入队即可安排用户成功通知。
      if (persist_on_flush) {
        req->complete_user_request(0);
      }
      // 先入队再释放范围保护，让后续重叠写只能排在本批之后。
      req->release_cell();
    }
  }

  // 解锁后不再访问请求，必要时投递追加任务。
  if (need_finisher) {
    this->enlist_op_appender();
  }

  // 使用预留引用逐个通知，通用操作会在锁内取走回调以防重复完成。
  for (auto &op : appending) {
    op->appending();
  }
}

// SSD 直接走通用追加入口，未使用单独的提前刷盘提示。
template <typename I>
void WriteLog<I>::setup_schedule_append(pwl::GenericLogOperationsVector &ops,
                                        bool do_early_flush,
                                        C_BlockIORequestT *req) {
  // 通用层把向量转为链表后回到本后端的排队逻辑。
  this->schedule_append(ops, req);
}

// 工作线程只尝试领取一批，后续批次由完成路径重新调度。
template <typename I>
void WriteLog<I>::append_scheduled_ops(void) {
  GenericLogOperations ops;
  ldout(m_image_ctx.cct, 20) << dendl;

  bool ops_remain = false;  // unused, no-op variable for SSD
  bool appending = false;   // unused, no-op variable for SSD
  // 通用层在主锁内检查追加权并从队首取出有限数量的操作。
  this->append_scheduled(ops, ops_remain, appending);

  // 有操作才登记内存条目并发起设备追加。
  if (ops.size()) {
    // 先确定条目在日志列表中的顺序和有效标记。
    alloc_op_log_entries(ops);
    // 追加任务的计数交由设备完成回调结清。
    append_op_log_entries(ops);
  } else {
    // 队列为空或其他线程已取得追加权，本次任务没有后续回调。
    this->m_async_append_ops--;
    this->m_async_op_tracker.finish_op();
  }
}

/*
 * Write and persist the (already allocated) write log entries and
 * data buffer allocations for a set of ops. The data buffer for each
 * of these must already have been persisted to its reserved area.
 */
// 本批先写控制块和数据，随后写入包含新空闲边界的根。
template <typename I>
void WriteLog<I>::append_op_log_entries(GenericLogOperations &ops) {
  // 空批次无法产生设备完成事件。
  ceph_assert(!ops.empty());
  ldout(m_image_ctx.cct, 20) << dendl;
  // 保留整批操作到根更新结束，此回调要求根写成功。
  Context *ctx = new LambdaContext([this, ops](int r) {
    assert(r == 0);
    ldout(m_image_ctx.cct, 20) << "Finished root update " << dendl;

    // 把本批交还通用层，标记完成、释放内存数据并将写入加入脏队列。
    auto captured_ops = std::move(ops);
    this->complete_op_log_entries(std::move(captured_ops), r);

    bool need_finisher = false;
    {
      // 设备写期间可能又有请求到达，持主锁重新检查队列和当前策略。
      std::lock_guard locker1(m_lock);
      bool persist_on_flush = this->get_persist_on_flush();
      // 达到控制块条目上限或要求逐写持久化时再安排一次领取。
      need_finisher = ((this->m_ops_to_append.size() >= CONTROL_BLOCK_MAX_LOG_ENTRIES) ||
                       !persist_on_flush);

      // 小批量也不能让队中同步点一直等待。
      if (!need_finisher) {
        need_finisher = has_sync_point_logs(this->m_ops_to_append);
      }
    }

    // 在结束根更新跟踪前先登记下一次追加任务。
    if (need_finisher) {
      this->enlist_op_appender();
    }
    // 此处结清的是根更新，数据追加有独立的在途计数。
    this->m_async_update_superblock--;
    this->m_async_op_tracker.finish_op();
  });
  // 空闲位置需跨越异步提交保存，数据写回调复制后释放。
  uint64_t *new_first_free_entry = new(uint64_t);
  // 数据写回调没有检查参数 r，直接继续排队更新根。
  Context *append_ctx = new LambdaContext(
    [this, new_first_free_entry, ops, ctx](int r) {
      std::shared_ptr<WriteLogPoolRoot> new_root;
      {
        ldout(m_image_ctx.cct, 20) << "Finished appending at "
                                   << *new_first_free_entry << dendl;
        utime_t now = ceph_clock_now();
        // 记录的是日志数据写结束时间，尚未计入后续根写。
        for (auto &operation : ops) {
          operation->log_append_comp_time = now;
        }

        // 先取追加锁再取主锁，与回收修改根快照时的锁序一致。
        std::lock_guard locker(this->m_log_append_lock);
        std::lock_guard locker1(m_lock);
        // 当前批仍应持有追加权，清除标志后下一批才能领取。
        assert(this->m_appending);
        this->m_appending = false;
        // 从最新内存根复制，保留回收路径可能推进的有效起点。
        new_root = std::make_shared<WriteLogPoolRoot>(pool_root);
        // 同时推进内存根和本次待写快照的空闲边界。
        pool_root.first_free_entry = *new_first_free_entry;
        new_root->first_free_entry = *new_first_free_entry;
        // 两份根已经取得位置值，释放跨回调保存的游标。
        delete new_first_free_entry;
        // 持锁将快照与该批完成动作入队，避免根更新顺序倒置。
        schedule_update_root(new_root, ctx);
      }
      // 根更新已另行登记，可以结束本次数据追加任务。
      this->m_async_append_ops--;
      this->m_async_op_tracker.finish_op();
    });
  // Append logs and update first_free_update
  // 先启动数据阶段，设备完成后才会调用上面的追加回调。
  append_ops(ops, append_ctx, new_first_free_entry);
}

// 通用层在日志完成后撤销内存副本，读映射仍指向该条目。
template <typename I>
void WriteLog<I>::release_ram(std::shared_ptr<GenericLogEntry> log_entry) {
  // 清除列表时与命中读复制引用共用条目锁。
  log_entry->remove_cache_bl();
}

// 在主锁内按操作顺序登记待写入设备的条目。
template <typename I>
void WriteLog<I>::alloc_op_log_entries(GenericLogOperations &ops) {
  // 使用可解锁的锁对象，缓存状态序列化后会在提交元数据前释放它。
  std::unique_lock locker(m_lock);

  // 每个操作贡献一个条目，同批按链表顺序加入内存日志。
  for (auto &operation : ops) {
    auto &log_entry = operation->get_log_entry();
    // 有效位会写入控制块，追加完成状态仍需等根更新。
    log_entry->ram_entry.set_entry_valid(true);
    m_log_entries.push_back(log_entry);
    ldout(m_image_ctx.cct, 20) << "operation=[" << *operation << "]" << dendl;
  }
  // 只有空池首次变为非空才需要为这次变化写镜像元数据。
  if (m_cache_state->empty && !m_log_entries.empty()) {
    m_cache_state->empty = false;
    // 先刷新状态中的空间等统计，再交给元数据写路径。
    this->update_image_cache_state();
    this->write_image_cache_state(locker);
  }
}

// 通用层已持读者共享锁和主锁，并已把本批从脏队列转为在途。
template <typename I>
void WriteLog<I>::construct_flush_entries(pwl::GenericLogEntries entries_to_flush,
					  DeferredContexts &post_unlock,
					  bool has_write_entry) {
  // snapshot so we behave consistently
  // 固定整批的失效语义，异步执行时不再读取可能变化的标志。
  bool invalidating = this->m_invalidating;

  // 失效时跳过数据回写，纯丢弃批次也无须从设备取数据。
  if (invalidating || !has_write_entry) {
    // 逐条申请回写范围保护，让重叠操作等待前一条释放。
    for (auto &log_entry : entries_to_flush) {
      GuardedRequestFunctionContext *guarded_ctx =
        new GuardedRequestFunctionContext([this, log_entry, invalidating]
          (GuardedRequestFunctionContext &guard_ctx) {
            // 记录取得的范围凭据，完成链据此唤醒被阻塞的回写。
            log_entry->m_cell = guard_ctx.cell;
            // 通用完成链负责释放保护、刷下层缓存并在错误时重新排入脏队列。
            Context *ctx = this->construct_flush_entry(log_entry, invalidating);

            // 非失效时包装实际丢弃动作，失效时保留原完成链。
            if (!invalidating) {
              ctx = new LambdaContext([this, log_entry, ctx](int r) {
                // 通过镜像队列异步下发，避免在申请范围保护的调用栈中执行回写。
                m_image_ctx.op_work_queue->queue(new LambdaContext(
	          [this, log_entry, ctx](int r) {
	            ldout(m_image_ctx.cct, 15) << "flushing:" << log_entry
                                               << " " << *log_entry << dendl;
	            // 丢弃条目自行提供镜像范围及粒度，结果交回通用完成链。
	            log_entry->writeback(this->m_image_writeback, ctx);
	          }), 0);
	      });
            }
            // 有包装时启动异步下发，失效时直接进入完成链。
            ctx->complete(0);
        });
      // 若范围已被占用，保护器会保留上下文等待释放。
      this->detain_flush_guard_request(log_entry, guarded_ctx);
    }
  } else {
    // 混合批次保留原条目顺序，另建只包含有数据写入的两个向量。
    int count = entries_to_flush.size();
    std::vector<std::shared_ptr<GenericWriteLogEntry>> write_entries;
    std::vector<bufferlist *> read_bls;

    // 用批次总数作为容量上限，丢弃不会占用读取槽位。
    write_entries.reserve(count);
    read_bls.reserve(count);

    // 逐条筛出普通写和重复写，丢弃不分配数据缓冲。
    for (auto &log_entry : entries_to_flush) {
      if (log_entry->is_write_entry()) {
	// 缓冲对象须跨越设备读，批读回调取走内容后释放。
	bufferlist *bl = new bufferlist;
	auto write_entry = static_pointer_cast<WriteLogEntry>(log_entry);
	// 在读者共享锁保护下登记设备读，回收须等计数归零。
	write_entry->inc_bl_refs();
	// 把条目与目标缓冲按同一下标配对。
	write_entries.push_back(write_entry);
	read_bls.push_back(bl);
      }
    }

    // 批读完成后按原批次安排回写，此回调未根据读结果 r 分支。
    Context *ctx = new LambdaContext(
      [this, entries_to_flush, read_bls](int r) {
        // 下标只随有数据的条目前进，混入丢弃不会错位。
        int i = 0;
	GuardedRequestFunctionContext *guarded_ctx = nullptr;

	// 按原顺序为每个条目建立受范围保护的后续动作。
	for (auto &log_entry : entries_to_flush) {
	  // 有数据的条目从紧凑排列的读结果中取下一份。
	  if (log_entry->is_write_entry()) {
	    bufferlist captured_entry_bl;
	    // 先移走数据引用，再销毁临时列表并推进读下标。
	    captured_entry_bl.claim_append(*read_bls[i]);
	    delete read_bls[i++];

	    // 将数据捕获到回调中，即使范围暂时被占用也能保留到下发。
	    guarded_ctx = new GuardedRequestFunctionContext([this, log_entry, captured_entry_bl]
              (GuardedRequestFunctionContext &guard_ctx) {
                // 保存保护凭据，让下层写结束时能释放相应范围。
                log_entry->m_cell = guard_ctx.cell;
                // 为正常回写创建完成链，失败时由通用层重新排队。
                Context *ctx = this->construct_flush_entry(log_entry, false);

	        // 将缓冲和完成链一并交给镜像操作队列。
	        m_image_ctx.op_work_queue->queue(new LambdaContext(
	          [this, log_entry, entry_bl=std::move(captured_entry_bl), ctx](int r) {
		    auto captured_entry_bl = std::move(entry_bl);
		    ldout(m_image_ctx.cct, 15) << "flushing:" << log_entry
			                       << " " << *log_entry << dendl;
		    // 按动态条目类型调用普通写或重复写，数据取自已裁掉填充的设备读。
		    log_entry->writeback_bl(this->m_image_writeback, ctx,
                                            std::move(captured_entry_bl));
	          }), 0);
	      });
	  } else {
	    // 混合批次中的丢弃没有对应的读缓冲，直接使用条目元数据。
	    guarded_ctx = new GuardedRequestFunctionContext([this, log_entry]
              (GuardedRequestFunctionContext &guard_ctx) {
                // 丢弃也要记录保护范围并使用相同的回写完成链。
                log_entry->m_cell = guard_ctx.cell;
                Context *ctx = this->construct_flush_entry(log_entry, false);
	        // 将无载荷的操作异步交给镜像线程。
	        m_image_ctx.op_work_queue->queue(new LambdaContext(
		  [this, log_entry, ctx](int r) {
		    ldout(m_image_ctx.cct, 15) << "flushing:" << log_entry
                                               << " " << *log_entry << dendl;
		    // 由丢弃条目的回写接口将范围和粒度传给下层。
		    log_entry->writeback(this->m_image_writeback, ctx);
		  }), 0);
            });
	  }
          // 同一批中的写和丢弃都经过回写保护器，重叠范围不能同时放行。
          this->detain_flush_guard_request(log_entry, guarded_ctx);
	}
      });

    // 先一次提交本批有数据的读，完成后才进入逐条回写阶段。
    aio_read_data_blocks(write_entries, read_bls, ctx);
  }
}

// 后台每次唤醒分轮推动日志回收、延迟写和脏数据回写。
template <typename I>
void WriteLog<I>::process_work() {
  CephContext *cct = m_image_ctx.cct;
  // 限制连续工作轮数，仍有请求时重新排队。
  int max_iterations = 4;
  bool wake_up_requested = false;
  // 两档水位按可分配容量计算，排除环前保留区和预留空块。
  uint64_t aggressive_high_water_bytes =
      this->m_bytes_allocated_cap * AGGRESSIVE_RETIRE_HIGH_WATER;
  uint64_t high_water_bytes = this->m_bytes_allocated_cap * RETIRE_HIGH_WATER;

  ldout(cct, 20) << dendl;

  // 首轮无条件执行，后续只响应执行期间新到的唤醒请求。
  do {
    {
      // 持主锁消费当前唤醒标志，之后的新请求会重新置位。
      std::lock_guard locker(m_lock);
      this->m_wake_up_requested = false;
    }
    // 分配遇阻、关闭、失效或超过普通水位都触发回收尝试。
    if (this->m_alloc_failed_since_retire || (this->m_shutting_down) ||
        this->m_invalidating || m_bytes_allocated > high_water_bytes) {
      ldout(m_image_ctx.cct, 10) << "alloc_fail=" << this->m_alloc_failed_since_retire
                                 << ", allocated > high_water="
                                 << (m_bytes_allocated > high_water_bytes)
                                 << dendl;
      // 关闭、失效和高压力时放宽每轮目标条目数，实际按整组回收。
      retire_entries((this->m_shutting_down || this->m_invalidating ||
                      m_bytes_allocated > aggressive_high_water_bytes)
                    ? MAX_ALLOC_PER_TRANSACTION : MAX_FREE_PER_TRANSACTION);
    }
    // 先重试等待资源的写，真正归还空间后回收回调还会重试。
    this->dispatch_deferred_writes();
    // 推进脏条目回写，使更多写条目满足回收条件。
    this->process_writeback_dirty_entries();
    {
      // 在主锁下读取本轮工作期间是否有人请求再跑一轮。
      std::lock_guard locker(m_lock);
      wake_up_requested = this->m_wake_up_requested;
    }
  // 达到轮次上限就把剩余工作留给下一次调度。
  } while (wake_up_requested && --max_iterations > 0);

  {
    // 清除已调度标志和复查唤醒请求必须在同一临界区内。
    std::lock_guard locker(m_lock);
    this->m_wake_up_scheduled = false;
    // Reschedule if it's still requested
    // 即使上次检查之后才收到唤醒，也会在退出前重新安排工作。
    if (this->m_wake_up_requested) {
      this->wake_up();
    }
  }
}

/**
 * Retire up to MAX_ALLOC_PER_TRANSACTION of the oldest log entries
 * that are eligible to be retired. Returns true if anything was
 * retired.
 *
*/
// 只从最老条目开始尝试整组回收，返回真表示已安排根更新。
template <typename I>
bool WriteLog<I>::retire_entries(const unsigned long int frees_per_tx) {
  CephContext *cct = m_image_ctx.cct;
  GenericLogEntriesVector retiring_entries;
  uint64_t initial_first_valid_entry;
  uint64_t first_valid_entry;

  // 回收锁串行化队首筛选和根更新入队，不跨越异步设备写。
  std::lock_guard retire_locker(this->m_log_retire_lock);
  ldout(cct, 20) << "Look for entries to retire" << dendl;
  {
    // Entry readers can't be added while we hold m_entry_reader_lock
    // 先独占读者锁，阻止命中读和回写在检查读计数之后新增引用。
    RWLock::WLocker entry_reader_locker(this->m_entry_reader_lock);
    // 再持主锁检查完成状态并修改日志队列，锁序与读侧一致。
    std::lock_guard locker(m_lock);
    // 保存原边界用于校验，局部游标先行计算本批新边界。
    initial_first_valid_entry = m_first_valid_entry;
    first_valid_entry = m_first_valid_entry;
    // 仅在组间检查回收数量，因此最后一组可能使总数超过目标。
    while (retiring_entries.size() < frees_per_tx && !m_log_entries.empty()) {
      GenericLogEntriesVector retiring_subentries;
      // 用队首条目的控制块地址划分本轮可一起释放的记录。
      uint64_t control_block_pos = m_log_entries.front()->log_entry_index;
      uint64_t data_length = 0;
      // 从当前队首顺序检查，遇到不可回收记录或下一控制块即停。
      for (auto it = m_log_entries.begin(); it != m_log_entries.end(); ++it) {
        // 普通写和重复写要求已完成、已刷回且无读者，丢弃和同步点仅检查完成。
        if (this->can_retire_entry(*it)) {
          // log_entry_index is valid after appending to SSD
          // 先检查可回收性再判断是否换组，下一组首条也可能阻止本轮回收。
          if ((*it)->log_entry_index != control_block_pos) {
            ldout(cct, 20) << "Old log_entry_index is " << control_block_pos
                           << ",New log_entry_index is "
                           << (*it)->log_entry_index
                           << ",data length is " << data_length << dendl;
            ldout(cct, 20) << "The log entry is " << *(*it) << dendl;
            // 下一控制块地址变小时按越过环尾计算，校验时跳过保留区。
            if ((*it)->log_entry_index < control_block_pos) {
              ceph_assert((*it)->log_entry_index ==
                  (control_block_pos + data_length + MIN_WRITE_ALLOC_SSD_SIZE) %
                  this->m_log_pool_size + DATA_RING_BUFFER_OFFSET);
            } else {
              // 未回绕时下一组紧跟本组控制块及全部对齐数据。
              ceph_assert((*it)->log_entry_index == control_block_pos +
                  data_length + MIN_WRITE_ALLOC_SSD_SIZE);
            }
            // 边界条目留给下一轮，不能并入当前组。
            break;
          } else {
            // 同组条目先暂存，确认整组可以移除前不改动队列。
            retiring_subentries.push_back(*it);
            // 只有普通写和重复写在控制块之外占用数据空间。
            if ((*it)->is_write_entry()) {
              data_length += (*it)->get_aligned_data_size();
            }
          }
        } else {
          // 任一检查失败就撤销本组候选，不能留下半个控制块。
          retiring_subentries.clear();
          break;
        }
      }
      // SSD: retiring_subentries in a span
      // 只有保留下来的完整组才能从内存日志摘除。
      if (!retiring_subentries.empty()) {
        for (auto it = retiring_subentries.begin();
            it != retiring_subentries.end(); it++) {
          // 每次弹出前确认队首仍与候选顺序一致。
          ceph_assert(m_log_entries.front() == *it);
          m_log_entries.pop_front();
          // 用数据量或脏字节识别写和丢弃，排除没有范围的同步点。
          if ((*it)->write_bytes() > 0 || (*it)->bytes_dirty() > 0) {
            auto gen_write_entry = static_pointer_cast<GenericWriteLogEntry>(*it);
            if (gen_write_entry) {
                // 在独占读者锁释放前撤销读映射，防止新读再引用待回收空间。
                this->m_blocks_to_log_entries.remove_log_entry(gen_write_entry);
            }
          }
        }

        ldout(cct, 20) << "span with " << retiring_subentries.size()
                       << " entries: control_block_pos=" << control_block_pos
                       << " data_length=" << data_length
                       << dendl;
        // 保留已摘除条目的引用，待根更新完成再统一扣减占用。
        retiring_entries.insert(
            retiring_entries.end(), retiring_subentries.begin(),
            retiring_subentries.end());

        // 新有效起点越过整个控制块及其对齐数据。
        first_valid_entry = control_block_pos + data_length +
            MIN_WRITE_ALLOC_SSD_SIZE;
        // 如果恰好到达或越过环尾，从数据环起点继续。
        if (first_valid_entry >= this->m_log_pool_size) {
          first_valid_entry = first_valid_entry % this->m_log_pool_size +
              DATA_RING_BUFFER_OFFSET;
        }
      } else {
        // 队首无法整组回收时终止，不能越过它释放后面的组。
        break;
      }
    }
  }
  // 已摘除至少一组才需要修改设备上的有效区。
  if (retiring_entries.size()) {
    ldout(cct, 20) << "Retiring " << retiring_entries.size() << " entries"
                   << dendl;

    // Advance first valid entry and release buffers
    uint64_t flushed_sync_gen;
    // 已退出读者和主锁临界区，改用追加锁串行修改内存根。
    std::lock_guard append_locker(this->m_log_append_lock);
    {
      // 按追加锁再主锁的顺序取得当前已刷回代次。
      std::lock_guard locker(m_lock);
      flushed_sync_gen = this->m_flushed_sync_gen;
    }

    // 非空回收必须推进边界，不能原地返还空间。
    ceph_assert(first_valid_entry != initial_first_valid_entry);
    // 复制最新根以保留并发追加已推进的空闲位置。
    auto new_root = std::make_shared<WriteLogPoolRoot>(pool_root);
    // 将已刷回代次与有效起点一起写入待提交的快照。
    new_root->flushed_sync_gen = flushed_sync_gen;
    new_root->first_valid_entry = first_valid_entry;
    // 同步推进内存根，让后续排队的快照继承这次回收。
    pool_root.flushed_sync_gen = flushed_sync_gen;
    pool_root.first_valid_entry = first_valid_entry;

    // 根写完成后才释放预算，此回调本身不根据 r 另行回滚。
    Context *ctx = new LambdaContext(
      [this, first_valid_entry, initial_first_valid_entry,
       retiring_entries](int r) {
        uint64_t allocated_bytes = 0;
        uint64_t cached_bytes = 0;
        uint64_t former_log_pos = 0;
        // 按原顺序重新计算实际占用，区分控制块、对齐数据和有效载荷。
        for (auto &entry : retiring_entries) {
          // 控制块位于数据环，零偏移不可能是有效条目地址。
          ceph_assert(entry->log_entry_index != 0);
          // 只有控制块地址改变时才计入一个新块，避免同组重复扣减。
          if (entry->log_entry_index != former_log_pos ) {
            // Space for control blocks
            allocated_bytes += MIN_WRITE_ALLOC_SSD_SIZE;
            former_log_pos = entry->log_entry_index;
          }
          // 写条目按有效长度扣缓存量，按向上取整后的长度扣分配量。
          if (entry->is_write_entry()) {
            cached_bytes += entry->write_bytes();
            // space for userdata
            allocated_bytes += entry->get_aligned_data_size();
          }
        }
        bool need_update_state = false;
        {
          // 在主锁内一起发布有效起点和可用空间，申请方不会看到半更新的预算。
          std::lock_guard locker(m_lock);
          m_first_valid_entry = first_valid_entry;
          // 核对块对齐与计数下界，防止无符号扣减下溢。
          ceph_assert(m_first_valid_entry % MIN_WRITE_ALLOC_SSD_SIZE == 0);
          ceph_assert(this->m_bytes_allocated >= allocated_bytes);
          this->m_bytes_allocated -= allocated_bytes;
          ceph_assert(this->m_bytes_cached >= cached_bytes);
          this->m_bytes_cached -= cached_bytes;
          // 等待根写期间可能有新追加，须复查队列后才能宣告空池。
          if (!m_cache_state->empty && m_log_entries.empty()) {
            m_cache_state->empty = true;
            // 更新内存状态并记下稍后需要写镜像元数据。
            this->update_image_cache_state();
            need_update_state = true;
          }

          ldout(m_image_ctx.cct, 20)
            << "Finished root update: initial_first_valid_entry="
            << initial_first_valid_entry << ", m_first_valid_entry="
            << m_first_valid_entry << ", release space = "
            << allocated_bytes << ", m_bytes_allocated="
            << m_bytes_allocated << ", release cached space="
            << cached_bytes << ", m_bytes_cached="
            << this->m_bytes_cached << dendl;

          // 归还空间后清除分配受阻标志，唤醒后台继续推进。
          this->m_alloc_failed_since_retire = false;
          this->wake_up();
        }
        // 仅发生非空到空的变化时才发起状态写。
        if (need_update_state) {
          // 重新持锁取得最新状态，序列化后由状态写路径解锁。
          std::unique_lock locker(m_lock);
          this->write_image_cache_state(locker);
        }

        // 在主锁外重派等待容量的写请求，并继续推进脏条目回写。
        this->dispatch_deferred_writes();
        this->process_writeback_dirty_entries();
        // 本次回收的根更新及关联工作到这里才结束跟踪。
        m_async_update_superblock--;
        this->m_async_op_tracker.finish_op();
      });

    // 仍持追加锁，取得主锁后按快照生成顺序排入根更新队列。
    std::lock_guard locker(m_lock);
    schedule_update_root(new_root, ctx);
  } else {
    ldout(cct, 20) << "Nothing to retire" << dendl;
    // 没有可回收的前缀，不提交根写也不归还预算。
    return false;
  }
  // 此时可能仍在等待设备完成，调用者不能据此认为空间已经可用。
  return true;
}

// 把一批操作按控制块容量和数据量分组，共用一次设备提交。
template <typename I>
void WriteLog<I>::append_ops(GenericLogOperations &ops, Context *ctx,
                             uint64_t* new_first_free_entry) {
  GenericLogEntriesVector log_entries;
  CephContext *cct = m_image_ctx.cct;
  // 分组阈值按有效载荷计算，另存因共享控制块可退回的字节数。
  uint64_t span_payload_len = 0;
  uint64_t bytes_to_free = 0;
  ldout(cct, 20) << "Appending " << ops.size() << " log entries." << dendl;

  // 从内存根记录的空闲位置开始，输出游标随每组排布推进。
  *new_first_free_entry = pool_root.first_free_entry;
  // 让所有组以及跨环拆分的写入共用一个完成动作。
  AioTransContext* aio = new AioTransContext(cct, ctx);

  utime_t now = ceph_clock_now();
  // 逐个记录同批起始时间，再决定当前操作是否要另起一组。
  for (auto &operation : ops) {
    operation->log_append_start_time = now;
    auto log_entry = operation->get_log_entry();

    // 加入当前条目前检查已有组，最后加入的数据可能使组大小越过阈值。
    if (log_entries.size() == CONTROL_BLOCK_MAX_LOG_ENTRIES ||
        span_payload_len >= SPAN_MAX_DATA_LEN) {
      // 每组只用一个控制块，多余预留等于其余条目数乘块大小。
      if (log_entries.size() > 1) {
        bytes_to_free += (log_entries.size() - 1) * MIN_WRITE_ALLOC_SSD_SIZE;
      }
      // 把已满组加入设备上下文，游标移到下一组起点。
      write_log_entries(log_entries, aio, new_first_free_entry);
      // 清空本组条目和长度，当前操作随后作为新组第一条。
      log_entries.clear();
      span_payload_len = 0;
    }
    // 累加有效数据量，丢弃和同步点只占条目名额。
    log_entries.push_back(log_entry);
    span_payload_len += log_entry->write_bytes();
  }
  // 即使末组只有零载荷的控制记录，也要写出控制块。
  if (!span_payload_len || !log_entries.empty()) {
    // 尾组按相同规则退回未用的控制块预算。
    if (log_entries.size() > 1) {
      bytes_to_free += (log_entries.size() - 1) * MIN_WRITE_ALLOC_SSD_SIZE;
    }
    // 最后一组与前面各组共享同一批设备完成通知。
    write_log_entries(log_entries, aio, new_first_free_entry);
  }

  {
    // 在主锁内更新运行时空闲位置，退回的仅是从未用到的预留。
    std::lock_guard locker1(m_lock);
    m_first_free_entry = *new_first_free_entry;
    m_bytes_allocated -= bytes_to_free;
  }
  // 尝试用节省的预算派发等待请求，此时本批尚未提交。
  this->dispatch_deferred_writes();

  // 统一提交所有分段，完成回调再安排写入新根。
  bdev->aio_submit(&aio->ioc);
}

// 布置一个控制块及紧随其后的各条数据，并更新下一组设备位置。
template <typename I>
void WriteLog<I>::write_log_entries(GenericLogEntriesVector log_entries,
                                    AioTransContext *aio, uint64_t *pos) {
  CephContext *cct = m_image_ctx.cct;
  ldout(m_image_ctx.cct, 20) << "pos=" << *pos << dendl;
  // 控制块起点必须在环内且按最小分配粒度对齐。
  ceph_assert(*pos >= DATA_RING_BUFFER_OFFSET &&
              *pos < this->m_log_pool_size &&
              *pos % MIN_WRITE_ALLOC_SSD_SIZE == 0);

  // The first block is for log entries
  // 先保留控制块地址，游标前移一个块指向首份数据。
  uint64_t control_block_pos = *pos;
  *pos += MIN_WRITE_ALLOC_SSD_SIZE;
  // 控制块正好占据设备末块时，数据要从环起点开始。
  if (*pos == this->m_log_pool_size) {
    *pos = DATA_RING_BUFFER_OFFSET;
  }

  // 元数据和载荷分开累积，全部数据位置确定后才编码控制块。
  std::vector<WriteLogCacheEntry> persist_log_entries;
  bufferlist data_bl;
  // 本组所有条目共用同一个控制块地址，供恢复和整组回收识别。
  for (auto &log_entry : log_entries) {
    log_entry->log_entry_index = control_block_pos;
    // Append data buffer for write operations
    // 只有普通写和重复写需要排布载荷。
    if (log_entry->is_write_entry()) {
      auto write_entry = static_pointer_cast<WriteLogEntry>(log_entry);
      // 此时条目缓存尚未释放，复制列表取得追加所需的数据引用。
      auto cache_bl = write_entry->get_cache_bl();
      // 每份载荷分别对齐，下一条可以独立从块边界读取。
      auto align_size = write_entry->get_aligned_data_size();
      // 先接有效数据，再补足本条占用的整块字节。
      data_bl.append(cache_bl);
      data_bl.append_zero(align_size - cache_bl.length());

      // 记录当前载荷在设备上的实际起点，区别于镜像内偏移。
      write_entry->ram_entry.write_data_pos = *pos;
      *pos += align_size;
      // 本条跨环时将超出设备末端的字节数加到数据环起点。
      if (*pos >= this->m_log_pool_size) {
        *pos = *pos % this->m_log_pool_size + DATA_RING_BUFFER_OFFSET;
      }
    }
    // push_back _after_ setting write_data_pos
    // 位置写定后复制元数据，否则重开后无法定位载荷。
    persist_log_entries.push_back(log_entry->ram_entry);
  }

  //aio write
  bufferlist bl;
  // 将整组描述编码进单个控制块。
  encode(persist_log_entries, bl);
  // 编码结果必须装得进首块，再补零至数据起点。
  ceph_assert(bl.length() <= MIN_WRITE_ALLOC_SSD_SIZE);
  bl.append_zero(MIN_WRITE_ALLOC_SSD_SIZE - bl.length());
  // 连接已逐条对齐的载荷，整组长度也应为块大小的整数倍。
  bl.append(data_bl);
  ceph_assert(bl.length() % MIN_WRITE_ALLOC_SSD_SIZE == 0);
  // 只有越过末端才拆写，恰好写到末端仍是单段。
  if (control_block_pos + bl.length() > this->m_log_pool_size) {
    //exceeds border, need to split
    uint64_t size = bl.length();
    bufferlist bl1;
    // 从列表头移出环尾能容纳的前缀，原列表保留回绕部分。
    bl.splice(0, this->m_log_pool_size - control_block_pos, &bl1);
    ceph_assert(bl.length() == (size - bl1.length()));

    ldout(cct, 20) << "write " << control_block_pos << "~"
		   << size << " spans boundary, split into "
		   << control_block_pos << "~" << bl1.length()
		   << " and " << DATA_RING_BUFFER_OFFSET << "~"
		   << bl.length() << dendl;
    // 前缀从控制块位置写到设备末端。
    bdev->aio_write(control_block_pos, bl1, &aio->ioc, false,
                    WRITE_LIFE_NOT_SET);
    // 余下部分跳过超级块保留区，与前缀共用设备上下文。
    bdev->aio_write(DATA_RING_BUFFER_OFFSET, bl, &aio->ioc, false,
                    WRITE_LIFE_NOT_SET);
  } else {
    ldout(cct, 20) << "write " << control_block_pos << "~"
                   << bl.length() << dendl;
    // 连续空间足够时一次登记整组写，由外层统一提交。
    bdev->aio_write(control_block_pos, bl, &aio->ioc, false,
                    WRITE_LIFE_NOT_SET);
  }
}

// 追加和回收共用根更新队列，防止分别覆盖对方推进的边界。
template <typename I>
void WriteLog<I>::schedule_update_root(
    std::shared_ptr<WriteLogPoolRoot> root, Context *ctx) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 15) << "New root: pool_size=" << root->pool_size
                 << " first_valid_entry=" << root->first_valid_entry
                 << " first_free_entry=" << root->first_free_entry
                 << " flushed_sync_gen=" << root->flushed_sync_gen
                 << dendl;
  // 入队前检查容量、有效起点和空闲位置是否符合环形布局。
  ceph_assert(is_valid_pool_root(*root));

  bool need_finisher;
  {
    // 调用方持主锁，检查空闲状态与追加更新记录不可分开。
    ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
    // 仅空队列且没有在途根写时需要首次投递，其他情况由已有任务接续。
    need_finisher = m_poolroot_to_update.empty() && !m_updating_pool_root;
    // 保留快照及独立回调，即使合并写也要分别完成各项工作。
    std::shared_ptr<WriteLogPoolRootUpdate> entry =
      std::make_shared<WriteLogPoolRootUpdate>(root, ctx);
    // 按逻辑更新登记在途计数和关闭跟踪，后续由各自回调结清。
    this->m_async_update_superblock++;
    this->m_async_op_tracker.start_op();
    // 按快照生成顺序排队，末项包含此前各次边界修改。
    m_poolroot_to_update.emplace_back(entry);
  }
  // 已有根写时不并行提交，交由其完成路径复查队列。
  if (need_finisher) {
    enlist_op_update_root();
  }
}

// 把根写调度移交后台队列，当前调用方可以退出持锁区。
template <typename I>
void WriteLog<I>::enlist_op_update_root() {
  Context *append_ctx = new LambdaContext([this](int r) {
    // 任务运行时再合并届时已经排队的更新。
    update_root_scheduled_ops();
  });
  this->m_work_queue.queue(append_ctx);
}

// 每次只允许一个批次写设备首块，后来的更新留到下一批。
template <typename I>
void WriteLog<I>::update_root_scheduled_ops() {
  ldout(m_image_ctx.cct, 20) << dendl;

  std::shared_ptr<WriteLogPoolRoot> root;
  WriteLogPoolRootUpdateList root_updates;
  Context *ctx = nullptr;
  {
    // 在主锁内一起检查在途标志并摘取待写队列。
    std::lock_guard locker(m_lock);
    // 已有线程接管根写，当前任务直接退出。
    if (m_updating_pool_root) {
      /* Another thread is appending */
      ldout(m_image_ctx.cct, 15) << "Another thread is updating pool root"
                                 << dendl;
      return;
    }
    // 有待写项才占用更新权，交换后新到记录进入空队列。
    if (m_poolroot_to_update.size()) {
      m_updating_pool_root = true;
      root_updates.swap(m_poolroot_to_update);
    }
  }
  // 正常调度必须取得至少一个根快照。
  ceph_assert(!root_updates.empty());
  ldout(m_image_ctx.cct, 15) << "Update root number: " << root_updates.size()
                             << dendl;
  // We just update the last one, and call all the completions.
  // 只提交最新的完整快照，较早记录的回调仍由本批持有。
  auto entry = root_updates.back();
  root = entry->root;

  // 将整批记录移入完成上下文，使其存活到设备回调。
  ctx = new LambdaContext([this, updates = std::move(root_updates)](int r) {
    ldout(m_image_ctx.cct, 15) << "Start to callback." << dendl;
    // 按本批入队顺序通知每个追加或回收动作。
    for (auto it = updates.begin(); it != updates.end(); it++) {
      Context *it_ctx = (*it)->ctx;
      // 同一次根写的结果交给所有被合并的等待方。
      it_ctx->complete(r);
    }
  });
  // 设备完成后先交还调度权，再触发这一批的业务回调。
  Context *append_ctx = new LambdaContext([this, ctx](int r) {
    ldout(m_image_ctx.cct, 15) << "Finish the update of pool root." << dendl;
    bool need_finisher = false;
    // 此处断言根写成功，没有安排失败重试。
    assert(r == 0);
    {
      // 在主锁内释放更新权并确认写入期间是否积累了下一批。
      std::lock_guard locker(m_lock);
      m_updating_pool_root = false;
      need_finisher = !m_poolroot_to_update.empty();
    }
    // 有积压时先投递下一批任务，随后才通知当前批次。
    if (need_finisher) {
      enlist_op_update_root();
    }
    // 此时已释放主锁，业务回调可以重新加锁更新日志状态。
    ctx->complete(r);
  });
  // 设备上下文携带调度回调，真正提交的只有本批最后一份根。
  AioTransContext* aio = new AioTransContext(m_image_ctx.cct, append_ctx);
  update_pool_root(root, aio);
}

// 运行期间按超级块格式异步覆盖设备首块。
template <typename I>
void WriteLog<I>::update_pool_root(std::shared_ptr<WriteLogPoolRoot> root,
                                   AioTransContext *aio) {
  bufferlist bl;
  SuperBlock superblock;
  // 将根快照装入带版本的外层结构，再编码到设备缓冲。
  superblock.root = *root;
  encode(superblock, bl);
  // 补零到最小分配单位，写入长度必须满足块对齐。
  bl.append_zero(MIN_WRITE_ALLOC_SSD_SIZE - bl.length());
  ceph_assert(bl.length() % MIN_WRITE_ALLOC_SSD_SIZE == 0);
  // 零偏移专供超级块使用，日志数据环不会覆盖这里。
  bdev->aio_write(0, bl, &aio->ioc, false, WRITE_LIFE_NOT_SET);
  // 提交后由设备完成入口接续排队和通知。
  bdev->aio_submit(&aio->ioc);
}

// 新建池时同步写根，让初始化调用方直接处理设备错误。
template <typename I>
int WriteLog<I>::update_pool_root_sync(
    std::shared_ptr<WriteLogPoolRoot> root) {
  bufferlist bl;
  SuperBlock superblock;
  // 初始根也沿用异步更新的封装和填充格式。
  superblock.root = *root;
  encode(superblock, bl);
  bl.append_zero(MIN_WRITE_ALLOC_SSD_SIZE - bl.length());
  ceph_assert(bl.length() % MIN_WRITE_ALLOC_SSD_SIZE == 0);
  // 返回首块写结果，由建池路径决定是否关闭设备。
  return bdev->write(0, bl, false);
}

// 单条读取通过一一对应的两个单元素向量复用批读。
template <typename I>
void WriteLog<I>::aio_read_data_block(std::shared_ptr<GenericWriteLogEntry> log_entry,
                                      bufferlist *bl, Context *ctx) {
  std::vector<std::shared_ptr<GenericWriteLogEntry>> log_entries = {std::move(log_entry)};
  std::vector<bufferlist *> bls {bl};
  // 读计数须在进入批读前登记，完成时会逐条扣减。
  aio_read_data_blocks(log_entries, bls, ctx);
}

// 前台命中补读和后台回写共用设备读与去填充逻辑。
template <typename I>
void WriteLog<I>::aio_read_data_blocks(
    std::vector<std::shared_ptr<GenericWriteLogEntry>> &log_entries,
    std::vector<bufferlist *> &bls, Context *ctx) {
  // 每个条目必须有独立对应的目标列表。
  ceph_assert(log_entries.size() == bls.size());

  //get the valid part
  // 捕获条目引用与目标地址，目标列表由读请求或回写回调保持有效。
  Context *read_ctx = new LambdaContext(
    [log_entries, bls, ctx](int r) {
      // 完成后逐条裁去填充，此处未先判断 r，切片依赖缓冲已足长。
      for (unsigned int i = 0; i < log_entries.size(); i++) {
        bufferlist valid_data_bl;
        auto write_entry = static_pointer_cast<WriteLogEntry>(log_entries[i]);
        // 普通写保留全部写入字节，重复写只保留模式本身。
        auto length = write_entry->ram_entry.is_write() ? write_entry->ram_entry.write_bytes
                                                        : write_entry->ram_entry.ws_datalen;

        // 先引用有效前缀，再清空原列表并换回不含填充的数据。
        valid_data_bl.substr_of(*bls[i], 0, length);
        bls[i]->clear();
        bls[i]->append(valid_data_bl);
        // 数据已由目标列表持有，释放此前为设备读取登记的引用。
        write_entry->dec_bl_refs();
      }
      // 全批裁剪和读计数释放后，将设备结果传给下一阶段。
      ctx->complete(r);
    });

  CephContext *cct = m_image_ctx.cct;
  // 所有条目及跨环分段使用同一个汇总上下文。
  AioTransContext *aio = new AioTransContext(cct, read_ctx);
  // 按条目元数据定位载荷，各目标列表保持原下标。
  for (unsigned int i = 0; i < log_entries.size(); i++) {
    WriteLogCacheEntry *log_entry = &log_entries[i]->ram_entry;

    // 丢弃和同步点没有可读载荷，不应进入该队列。
    ceph_assert(log_entry->is_write() || log_entry->is_writesame());
    // 以盘上实际保存的长度计算读取量，避免把重复范围当成模式。
    uint64_t len = log_entry->is_write() ? log_entry->write_bytes :
                                           log_entry->ws_datalen;
    // 设备读覆盖整块，尾部填充由完成回调统一去掉。
    uint64_t align_len = round_up_to(len, MIN_WRITE_ALLOC_SSD_SIZE);

    ldout(cct, 20) << "entry i=" << i << " " << log_entry->write_data_pos
                   << "~" << len << dendl;
    // 起始地址必须在数据环内，且本次至少读取一个块。
    ceph_assert(log_entry->write_data_pos >= DATA_RING_BUFFER_OFFSET &&
                log_entry->write_data_pos < pool_root.pool_size);
    ceph_assert(align_len);
    // 对齐后跨越设备末端才拆分，恰好到达环尾时无第二段。
    if (log_entry->write_data_pos + align_len > pool_root.pool_size) {
      // spans boundary, need to split
      // 第一段占满环尾，剩余字节从环起点补齐。
      uint64_t len1 = pool_root.pool_size - log_entry->write_data_pos;
      uint64_t len2 = align_len - len1;

      ldout(cct, 20) << "read " << log_entry->write_data_pos << "~"
                     << align_len << " spans boundary, split into "
                     << log_entry->write_data_pos << "~" << len1
                     << " and " << DATA_RING_BUFFER_OFFSET << "~"
                     << len2 << dendl;
      // 两段依次登记到同一输出列表，保留载荷的逻辑顺序。
      bdev->aio_read(log_entry->write_data_pos, len1, bls[i], &aio->ioc);
      // 第二段跳过设备头部的保留空间。
      bdev->aio_read(DATA_RING_BUFFER_OFFSET, len2, bls[i], &aio->ioc);
    } else {
      ldout(cct, 20) << "read " << log_entry->write_data_pos << "~"
                     << align_len << dendl;
      // 未跨环时从条目记录的位置读取全部对齐数据。
      bdev->aio_read(log_entry->write_data_pos, align_len, bls[i], &aio->ioc);
    }
  }
  // 完成整批登记后只提交一次，设备回调负责最终裁剪。
  bdev->aio_submit(&aio->ioc);
}

// 用户回调转交镜像工作队列，避免在日志调度的持锁现场直接执行。
template <typename I>
void WriteLog<I>::complete_user_request(Context *&user_req, int r) {
  // 请求基类负责限制通知次数，队列接管回调并传递结果码。
  m_image_ctx.op_work_queue->queue(user_req, r);
}

} // namespace ssd
} // namespace pwl
} // namespace cache
} // namespace librbd

// 为实际镜像上下文生成 SSD 日志模板实例。
template class librbd::cache::pwl::ssd::WriteLog<librbd::ImageCtx>;
