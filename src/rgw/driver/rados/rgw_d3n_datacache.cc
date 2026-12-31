// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_d3n_datacache.h"
#include "rgw_rest_client.h"
#include "rgw_auth_s3.h"
#include "rgw_op.h"
#include "rgw_common.h"
#include "rgw_auth_s3.h"
#include "rgw_op.h"
#include "rgw_crypt_sanitize.h"
#if defined(__linux__)
#include <features.h>
#endif

#if __has_include(<filesystem>)
#include <filesystem>
namespace efs = std::filesystem;
#else
#include <experimental/filesystem>
namespace efs = std::experimental::filesystem;
#endif

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 为本地异步写准备文件和独立缓冲区，提交由调用者完成。
int D3nCacheAioWriteRequest::d3n_libaio_prepare_write_op(bufferlist& bl, unsigned int len, string digest_oid, string cache_location)
{
  // 目录在初始化时已补齐分隔符，直接追加分块摘要。
  std::string location = cache_location + digest_oid;
  int r = 0;

  lsubdout(g_ceph_context, rgw_datacache, 20) << "D3nDataCache: " << __func__ << "(): Write To Cache, location=" << location << dendl;
  // 先分配控制块，打开文件失败时请求析构也会访问它。
  cb = new struct aiocb;
  // 新文件请求属主读写、同组及其他用户只读的权限。
  mode_t mode = S_IRUSR | S_IWUSR | S_IRGRP | S_IROTH;
  // 清零后写偏移从文件开头算起。
  memset(cb, 0, sizeof(struct aiocb));
  // 同名文件会在提交前被截断，后续准备失败也不会恢复旧内容。
  r = fd = ::open(location.c_str(), O_WRONLY | O_CREAT | O_TRUNC, mode);
  // 打开失败直接返回系统调用结果，尚无完成通知。
  if (fd < 0) {
    ldout(cct, 0) << "ERROR: D3nCacheAioWriteRequest::create_io: open file failed, errno=" << errno << ", location='" << location.c_str() << "'" << dendl;
    return r;
  }
  // 文件描述符已单独保留，成功返回值改为零。
  r = 0;

  // 非默认访问建议作用于整个文件，建议失败不阻断回填。
  if (g_conf()->rgw_d3n_l1_fadvise != POSIX_FADV_NORMAL)
    posix_fadvise(fd, 0, 0, g_conf()->rgw_d3n_l1_fadvise);
  cb->aio_fildes = fd;

  // 异步操作可能晚于读结果释放，按请求字节数另行分配。
  data = malloc(len);
  // 分配失败由上层销毁请求并关闭已打开的文件。
  if (!data) {
    ldout(cct, 0) << "ERROR: D3nCacheAioWriteRequest::create_io: memory allocation failed" << dendl;
    return -1;
  }
  // 控制块借用请求持有的数据，调用者须提供至少 len 字节。
  cb->aio_buf = data;
  memcpy((void*)data, bl.c_str(), len);
  // 完成回调也用这个请求长度记账。
  cb->aio_nbytes = len;

  return r;
}

// 构造时尚无可用容量，目录和链表由启动阶段设置。
D3nDataCache::D3nDataCache()
  : cct(nullptr), io_type(_io_type::ASYNC_IO), free_data_cache_size(0), outstanding_write_size(0)
{
  lsubdout(g_ceph_context, rgw_datacache, 5) << "D3nDataCache: " << __func__ << "()" << dendl;
}

// 用配置建立本进程的缓存状态并准备持久目录。
void D3nDataCache::init(CephContext *_cct) {
  // 启动阶段直接采用配置的字节上限，不按旧文件占用折算。
  cct = _cct;
  // coverity[missing_lock:SUPPRESS]
  free_data_cache_size = cct->_conf->rgw_d3n_l1_datacache_size;
  // 本次运行从空链开始，保留旧文件也不会据此重建链表。
  head = nullptr;
  tail = nullptr;
  // 配置路径须非空，后续以最后一个字符判断是否补斜杠。
  cache_location = cct->_conf->rgw_d3n_l1_datacache_persistent_path;
  if(cache_location.back() != '/') {
      cache_location += "/";
  }
  try {
    // 已有目录只在启用启动清理时遍历。
    if (efs::exists(cache_location)) {
      // d3n: evict the cache storage directory
      if (g_conf()->rgw_d3n_l1_evict_cache_on_start) {
        lsubdout(g_ceph_context, rgw, 5) << "D3nDataCache: init: evicting the persistent storage directory on start" << dendl;
        // 逐项递归删除目录内容，保留缓存根目录。
        for (auto& p : efs::directory_iterator(cache_location)) {
          efs::remove_all(p.path());
        }
      }
    } else {
      // create the cache storage directory
      lsubdout(g_ceph_context, rgw, 5) << "D3nDataCache: init: creating the persistent storage directory on start" << dendl;
      // 路径缺失时连同父目录创建，再设置缓存目录权限。
      efs::create_directories(cache_location);
      efs::permissions(cache_location, 
        efs::perms::owner_all | efs::perms::group_all | efs::perms::others_read);
    }
  // 文件系统异常只记日志，仍继续选择策略。
  } catch (const efs::filesystem_error& e) {
    lderr(g_ceph_context) << "D3nDataCache: init: ERROR initializing the cache storage directory '" << cache_location <<
                              "' : " << e.what() << dendl;
  }

  // 只接受按访问顺序和随机两种策略，其他配置触发断言。
  auto conf_eviction_policy = cct->_conf.get_val<std::string>("rgw_d3n_l1_eviction_policy");
  ceph_assert(conf_eviction_policy == "lru" || conf_eviction_policy == "random");
  // 按访问顺序淘汰时从链尾取块。
  if (conf_eviction_policy == "lru")
    eviction_policy = _eviction_policy::LRU;
  // 随机策略从摘要表选取条目。
  if (conf_eviction_policy == "random")
    eviction_policy = _eviction_policy::RANDOM;

// 支持下列接口时按配置设置线程数和请求数提示，空闲时间为两秒。
#if defined(HAVE_LIBAIO) && defined(__GLIBC__)
  // libaio setup
  struct aioinit ainit{0};
  ainit.aio_threads = cct->_conf.get_val<int64_t>("rgw_d3n_libaio_aio_threads");
  ainit.aio_num = cct->_conf.get_val<int64_t>("rgw_d3n_libaio_aio_num");
  ainit.aio_idle_time = 2;
  aio_init(&ainit);
#endif
}

// 同步辅助路径在文件写全且关闭成功后才登记分块。
int D3nDataCache::d3n_io_write(bufferlist& bl, unsigned int len, std::string digest_oid)
{
  D3nChunkDataInfo* chunk_info{nullptr};
  std::string location = cache_location + digest_oid;
  int r = 0;

  lsubdout(g_ceph_context, rgw_datacache, 20) << "D3nDataCache: " << __func__ << "(): location=" << location << dendl;

  {
    size_t nbytes = 0;
    // 由作用域退出触发关闭，并把延迟写错误留给外层检查。
    auto file_closer = [&r](FILE* fd) {
      if (fd != nullptr) {
        r = std::fclose(fd);
      }
      fd = nullptr;
    };

    // 以截断方式打开缓存文件，提前返回时也由智能指针关闭。
    std::unique_ptr<FILE, decltype(file_closer)> cache_file(
      fopen(location.c_str(), "w+"), file_closer);

    // 打开失败向上返回负的系统错误码。
    if (cache_file == nullptr) {
      ldout(cct, 0) << "ERROR: D3nDataCache::fopen file has return error, errno=" << errno << dendl;
      return -errno;
    }

    // 每项一字节，返回项数可直接与请求长度比较。
    nbytes = fwrite(bl.c_str(), 1, len, cache_file.get());
    // 短写按输入输出错误退出，文件可能已经包含部分数据。
    if (nbytes != len) {
      ldout(cct, 0) << "ERROR: D3nDataCache::io_write: fwrite has returned error: nbytes!=len, nbytes=" << nbytes << ", len=" << len << dendl;
      return -EIO;
    }
  }

  // Check whether fclose returned an error
  // 即使写入计数足够，关闭失败也不能发布表项。
  if (r != 0) {
    ldout(cct, 0) << "ERROR: D3nDataCache::fclose file has return error, errno=" << errno << dendl;
    return -errno;
  }

  { // update cache_map entries for new chunk in cache
    // 持表锁填入摘要和字节数，避免查询看到未填好的节点。
    const std::lock_guard l(d3n_cache_lock);
    chunk_info = new D3nChunkDataInfo;
    chunk_info->oid = digest_oid;
    chunk_info->set_ctx(cct);
    chunk_info->size = len;
    // 此辅助路径只插表，未挂入淘汰链或调整容量。
    d3n_cache_map.insert(pair<string, D3nChunkDataInfo*>(digest_oid, chunk_info));
  }

  return r;
}

// 通知线程从系统回传的指针找回原写请求。
void d3n_libaio_write_cb(sigval sigval)
{
  lsubdout(g_ceph_context, rgw_datacache, 30) << "D3nDataCache: " << __func__ << "()" << dendl;
  D3nCacheAioWriteRequest* c = static_cast<D3nCacheAioWriteRequest*>(sigval.sival_ptr);
  // 转交所属缓存处理，返回后请求已被销毁。
  c->priv_data->d3n_libaio_write_completion_cb(c);
}


// 收到通知后分两段更新缓存元数据，再释放异步资源。
void D3nDataCache::d3n_libaio_write_completion_cb(D3nCacheAioWriteRequest* c)
{
  D3nChunkDataInfo* chunk_info{nullptr};

  ldout(cct, 5) << "D3nDataCache: " << __func__ << "(): oid=" << c->oid << dendl;

  { // update cache_map entries for new chunk in cache
    // 在同一表锁内撤掉占位并发布节点，阻止同键回填插入其间。
    const std::lock_guard l(d3n_cache_lock);
    d3n_outstanding_write_list.erase(c->oid);
    chunk_info = new D3nChunkDataInfo;
    chunk_info->oid = c->oid;
    chunk_info->set_ctx(cct);
    // 此处未查询异步错误或实际写入量，直接采用请求字节数。
    chunk_info->size = c->cb->aio_nbytes;
    // 表锁释放后查询即可看到节点，此时还未必已经入链。
    d3n_cache_map.insert(pair<string, D3nChunkDataInfo*>(c->oid, chunk_info));
  }

  { // update free size
    // 另取淘汰锁更新容量，两个临界区之间允许其他查询进入。
    const std::lock_guard l(d3n_eviction_lock);
    // 从剩余预算扣除该块，同时撤销等量的在途计数。
    free_data_cache_size -= c->cb->aio_nbytes;
    outstanding_write_size -= c->cb->aio_nbytes;
    // 新回填的块放在最近访问端。
    lru_insert_head(chunk_info);
  }

  // 元数据已复制完毕，析构关闭文件并释放数据和控制块。
  delete c;
  c = nullptr;
}

// 提交一次线程通知式异步写，提交成功后由回调负责收尾。
int D3nDataCache::d3n_libaio_create_write_request(bufferlist& bl, unsigned int len, std::string oid)
{
  lsubdout(g_ceph_context, rgw_datacache, 30) << "D3nDataCache: " << __func__ << "(): Write To Cache, oid=" << oid << ", len=" << len << dendl;
  // 移交前由局部智能指针负责所有失败路径的资源回收。
  auto wr = std::make_unique<struct D3nCacheAioWriteRequest>(cct);
  int r = 0;

  // 打开或复制失败时未向系统提交，交给 put 撤销占位。
  if ((r = wr->d3n_libaio_prepare_write_op(bl, len, oid, cache_location)) < 0) {
    ldout(cct, 0) << "ERROR: D3nDataCache: " << __func__ << "() prepare libaio write op r=" << r << dendl;
    return r;
  }
  // 让系统在通知线程中调用入口函数，采用默认线程属性。
  wr->cb->aio_sigevent.sigev_notify = SIGEV_THREAD;
  wr->cb->aio_sigevent.sigev_notify_function = d3n_libaio_write_cb;
  wr->cb->aio_sigevent.sigev_notify_attributes = nullptr;
  // 回传请求本身，并预先写好回调需要的键和缓存指针。
  wr->cb->aio_sigevent.sigev_value.sival_ptr = (void*)(wr.get());
  wr->oid = oid;
  wr->priv_data = this;

  // 非零表示提交失败，不能依赖完成回调释放请求。
  if ((r = ::aio_write(wr->cb)) != 0) {
    ldout(cct, 0) << "ERROR: D3nDataCache: " << __func__ << "() aio_write r=" << r << dendl;
    return r;
  }

  // 系统已接收请求，放弃局部所有权并由通知回调删除。
  // wr will be deleted when the write is successful and d3n_libaio_write_completion_cb gets called
  // coverity[RESOURCE_LEAK:FALSE]
  wr.release();

  return r;
}

// 为已交付的读结果尝试回填，重复写或空间不足时直接放弃。
void D3nDataCache::put(bufferlist& bl, unsigned int len, std::string& oid)
{
  size_t sr = 0;
  uint64_t freed_size = 0, _free_data_cache_size = 0, _outstanding_write_size = 0;
  // 以底层对象名的摘要统一表键、在途键和文件名。
  std::string digest_oid = D3nL1CacheRequest::generate_oid_digest(oid);
  ldout(cct, 10) << "D3nDataCache::" << __func__ << "(): oid=" << oid << ", digest_oid=" << digest_oid << ", len=" << len << dendl;
  {
    // 将查重和占位放在同一临界区，避免两个读取同时截断同名文件。
    const std::lock_guard l(d3n_cache_lock);
    std::unordered_map<string, D3nChunkDataInfo*>::iterator iter = d3n_cache_map.find(digest_oid);
    // 已有表项时直接跳过，这里不再检查文件长度。
    if (iter != d3n_cache_map.end()) {
      ldout(cct, 10) << "D3nDataCache::" << __func__ << "(): data already cached, no rewrite" << dendl;
      return;
    }
    auto it = d3n_outstanding_write_list.find(digest_oid);
    // 上一次写尚未发布表项时也不重复提交。
    if (it != d3n_outstanding_write_list.end()) {
      ldout(cct, 10) << "D3nDataCache: NOTE: data put in cache already issued, no rewrite" << dendl;
      return;
    }
    // 先占用摘要，再释放表锁进行可能耗时的淘汰。
    d3n_outstanding_write_list.insert(digest_oid);
  }
  {
    // 在淘汰锁内取得一致的容量快照，此时尚未预留本次长度。
    const std::lock_guard l(d3n_eviction_lock);
    _free_data_cache_size = free_data_cache_size;
    _outstanding_write_size = outstanding_write_size;
  }
  ldout(cct, 20) << "D3nDataCache: Before eviction _free_data_cache_size:" << _free_data_cache_size << ", _outstanding_write_size:" << _outstanding_write_size << ", freed_size:" << freed_size << dendl;
  // 每轮按快照扣除在途量，再加上本次累计回收的字节。
  while (len > (_free_data_cache_size - _outstanding_write_size + freed_size)) {
    ldout(cct, 20) << "D3nDataCache: enter eviction" << dendl;
    // 按访问顺序淘汰每次只摘一个尾节点。
    if (eviction_policy == _eviction_policy::LRU) {
      sr = lru_eviction();
    // 随机策略按表中位置选择一个分块。
    } else if (eviction_policy == _eviction_policy::RANDOM) {
      sr = random_eviction();
    } else {
      ldout(cct, 0) << "D3nDataCache: Warning: unknown cache eviction policy, defaulting to lru eviction" << dendl;
      // 未识别的策略回退到链尾淘汰。
      sr = lru_eviction();
    }
    // 只把零视为没有进展，不能识别转成无符号数的负一。
    if (sr == 0) {
      ldout(cct, 2) << "D3nDataCache: Warning: eviction was not able to free disk space, not writing to cache" << dendl;
      // 这里未持表锁就撤销占位，提前退出也未回记此前回收量。
      d3n_outstanding_write_list.erase(digest_oid);
      return;
    }
    ldout(cct, 20) << "D3nDataCache: completed eviction of " << sr << " bytes" << dendl;
    // 将本轮估算的回收量并入下一轮容量判断。
    freed_size += sr;
  }
  int r = 0;
  // 空间判断通过后才复制数据并提交，期间容量快照可能变化。
  r = d3n_libaio_create_write_request(bl, len, digest_oid);
  if (r < 0) {
    // 提交失败没有通知线程接手，持表锁清掉占位以便后续重试。
    const std::lock_guard l(d3n_cache_lock);
    d3n_outstanding_write_list.erase(digest_oid);
    ldout(cct, 1) << "D3nDataCache: create_aio_write_request fail, r=" << r << dendl;
    return;
  }

  // 提交后才加锁记账，不能据此假定回调一定晚于这次更新。
  const std::lock_guard l(d3n_eviction_lock);
  // 先归还淘汰量，再将本次请求计入在途字节。
  free_data_cache_size += freed_size;
  outstanding_write_size += len;
}

// 同时检查内存记录和当前文件大小，命中才刷新访问顺序。
bool D3nDataCache::get(const string& oid, const off_t len)
{
  // 持表锁直到节点移位或删除完成，期间还会嵌套取得淘汰锁。
  const std::lock_guard l(d3n_cache_lock);
  bool exist = false;
  // 用与回填相同的摘要定位文件。
  std::string digest_oid = D3nL1CacheRequest::generate_oid_digest(oid);
  string location = cache_location + digest_oid;

  lsubdout(g_ceph_context, rgw_datacache, 20) << "D3nDataCache: " << __func__ << "(): oid=" << oid << ", digest_oid=" << digest_oid << ", location=" << location << dendl;
  std::unordered_map<string, D3nChunkDataInfo*>::iterator iter = d3n_cache_map.find(digest_oid);
  // 未登记的文件即使留在磁盘上也不会命中。
  if (!(iter == d3n_cache_map.end())) {
    // check inside cache whether file exists or not!!!! then make exist true;
    struct D3nChunkDataInfo* chdo = iter->second;
    struct stat st;
    // 查询文件状态时仍持表锁，实际读文件发生在函数返回后。
    int r = stat(location.c_str(), &st);
    // 请求较短也会判为失配，不能只凭文件足够长就命中。
    if ( r != -1 && st.st_size == len) { // file exists and contains required data range length
      exist = true;
      /*LRU*/
      /*get D3nChunkDataInfo*/
      // 在淘汰锁内先摘后插，把命中块移到链头。
      const std::lock_guard l(d3n_eviction_lock);
      lru_remove(chdo);
      lru_insert_head(chdo);
    } else {
      // 文件缺失、查询失败或长度不同都移除表项。
      d3n_cache_map.erase(digest_oid);
      // 摘链后释放节点，此处未删除文件或返还容量。
      const std::lock_guard l(d3n_eviction_lock);
      lru_remove(chdo);
      delete chdo;
      exist = false;
    }
  }
  // 命中只反映检查时的状态，并未固定文件供后续读取。
  return exist;
}

// 从摘要表随机删除一项，返回节点记录的字节数。
size_t D3nDataCache::random_eviction()
{
  lsubdout(g_ceph_context, rgw_datacache, 20) << "D3nDataCache: " << __func__ << "()" << dendl;
  int n_entries = 0;
  int random_index = 0;
  size_t freed_size = 0;
  D3nChunkDataInfo* del_entry;
  string del_oid, location;
  {
    // 持表锁从确定候选总数一直到删除选中项。
    const std::lock_guard l(d3n_cache_lock);
    n_entries = d3n_cache_map.size();
    // 空表返回值会转换为 size_t 的最大值。
    if (n_entries <= 0) {
      return -1;
    }
    srand (time(NULL));
    // 在有效下标内抽取位置，再从表头移动到该项。
    random_index = ceph::util::generate_random_number<int>(0, n_entries-1);
    std::unordered_map<string, D3nChunkDataInfo*>::iterator iter = d3n_cache_map.begin();
    std::advance(iter, random_index);
    // 摘要和大小必须在释放节点前保存。
    del_oid = iter->first;
    del_entry =  iter->second;
    ldout(cct, 20) << "D3nDataCache: random_eviction: index:" << random_index << ", free size: " << del_entry->size << dendl;
    freed_size = del_entry->size;
    // 这里直接释放节点，没有从双向链表摘除。
    delete del_entry;
    del_entry = nullptr;
    d3n_cache_map.erase(del_oid); // oid
  }

  // 解锁后才删除文件，未根据删除结果修正回收量。
  location = cache_location + del_oid;
  ::remove(location.c_str());
  return freed_size;
}

// 先从访问链摘尾，再单独删除摘要映射和本地文件。
size_t D3nDataCache::lru_eviction()
{
  lsubdout(g_ceph_context, rgw_datacache, 20) << "D3nDataCache: " << __func__ << "()" << dendl;
  int n_entries = 0;
  size_t freed_size = 0;
  D3nChunkDataInfo* del_entry;
  string del_oid, location;

  {
    // 在淘汰锁内选取并摘下当前最久未访问的节点。
    const std::lock_guard l(d3n_eviction_lock);
    del_entry = tail;
    // 空链返回零，让回填方停止尝试腾空间。
    if (del_entry == nullptr) {
      ldout(cct, 2) << "D3nDataCache: lru_eviction: del_entry=null_ptr" << dendl;
      return 0;
    }
    // 摘链不删除表项，释放淘汰锁后查表路径仍可能看到该节点。
    lru_remove(del_entry);
  }

  {
    // 此时已放开淘汰锁，避免与命中路径按相反顺序嵌套取锁。
    const std::lock_guard l(d3n_cache_lock);
    n_entries = d3n_cache_map.size();
    // 这里只复查表是否为空，空表时已摘下的节点不会在此释放。
    if (n_entries <= 0) {
      ldout(cct, 2) << "D3nDataCache: lru_eviction: cache_map.size<=0" << dendl;
      return -1;
    }
    // 按先前节点保存的摘要删键，未复查映射是否仍指向该节点。
    del_oid = del_entry->oid;
    ldout(cct, 20) << "D3nDataCache: lru_eviction: oid to remove: " << del_oid << dendl;
    d3n_cache_map.erase(del_oid); // oid
  }
  // 释放前保留字节数，供调用者累计本次回收量。
  freed_size = del_entry->size;
  delete del_entry;
  location = cache_location + del_oid;
  // 文件删除结果未参与返回值，回收量来自节点记录。
  ::remove(location.c_str());
  return freed_size;
}
