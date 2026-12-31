// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_rados.h"
#include <curl/curl.h>

#include "rgw_common.h"

#include <unistd.h>
#include <signal.h>
#include "include/Context.h"
#include "include/lru.h"
#include "rgw_d3n_cacherequest.h"


/*D3nDataCache*/
// 异步写请求通过缓存实例回到原来的分块表。
struct D3nDataCache;


// 同一分块节点由摘要表定位，并通过前后指针参与淘汰。
struct D3nChunkDataInfo : public LRUObject {
	// 保存所属网关的上下文指针。
	CephContext *cct;
	// 记录本地文件的预期字节数，淘汰时据此估算回收量。
	uint64_t size;
	// 当前命中路径只调整链表位置，未更新访问时间。
	time_t access_time;
	// 当前读写路径直接拼接目录与摘要，不依赖此地址。
	std::string address;
	// 这里保存原始对象名的摘要，也是缓存文件名。
	std::string oid;
	// 命中判断查表并核对文件大小，未检查此标志。
	bool complete;
	// 前驱更靠近最近访问的链头。
	struct D3nChunkDataInfo* lru_prev;
	// 后继更靠近优先淘汰的链尾。
	struct D3nChunkDataInfo* lru_next;

	// 初始大小为零，入表前由写路径填入长度。
	D3nChunkDataInfo(): size(0) {}

	// 在分块发布前关联缓存所用的上下文。
	void set_ctx(CephContext *_cct) {
		cct = _cct;
	}

	void dump(Formatter *f) const;
};

// 一次本地异步写持有独立的数据副本，直到提交失败或完成通知到达。
struct D3nCacheAioWriteRequest {
	// 回调凭摘要把同一键从在途集合移到分块表。
	std::string oid;
	// 请求拥有这段连续内存，原读缓冲区可先释放。
	void *data = nullptr;
	// 打开文件后一直持有描述符，初值表示尚未打开。
	int fd = -1;
	// 控制块向系统传递缓冲区、请求长度和通知方式。
	struct aiocb *cb = nullptr;
	// 回调借用缓存实例，实例必须存活到通知处理结束。
	D3nDataCache *priv_data = nullptr;
	// 准备写入时沿用发起方的上下文。
	CephContext *cct = nullptr;

	// 构造阶段尚未分配控制块，提交路径随后调用准备函数。
	D3nCacheAioWriteRequest(CephContext *_cct) : cct(_cct) {}
	// 复制前 len 字节并打开摘要文件，成功时尚未提交写操作。
	int d3n_libaio_prepare_write_op(bufferlist& bl, unsigned int len, std::string oid, std::string cache_location);

  // 析构依赖准备阶段已分配控制块，提交失败也从这里释放资源。
  ~D3nCacheAioWriteRequest() {
    ::close(fd);
    free(data);
    // 数据副本已释放，清掉控制块中的借用指针。
    cb->aio_buf = nullptr;
		delete(cb);
  }
};

// 维护网关本地的读缓存，分块表只在当前进程内可见。
struct D3nDataCache {

private:
  // 摘要映射到分块节点，查表后还要核对磁盘文件。
  std::unordered_map<std::string, D3nChunkDataInfo*> d3n_cache_map;
  // 同一摘要在回填期间占位，避免并发读取重复发起写入。
  std::set<std::string> d3n_outstanding_write_list;
  // 查表、检查占位和登记新写入共用此锁。
  std::mutex d3n_cache_lock;
  // 容量计数和双向链表由此锁保护，命中时在表锁内再取它。
  std::mutex d3n_eviction_lock;

  // 初始化时借用网关配置上下文。
  CephContext *cct;
  // 保留三种传输方式的标识，当前 put 直接提交异步写。
  enum class _io_type {
    // 同步辅助函数使用标准文件流。
    SYNC_IO = 1,
    // 构造时默认选择异步方式。
    ASYNC_IO = 2,
    // 当前回填路径未按此值调用文件发送接口。
    SEND_FILE = 3
  } io_type;
  // 容量不足时按链尾顺序或随机表项选择牺牲块。
  enum class _eviction_policy {
    LRU=0, RANDOM=1
  } eviction_policy;

  // 异步写实际通过控制块配置线程通知，未使用此信号动作。
  struct sigaction action;
  // 剩余预算以字节计，判断能否接纳新块时还要扣除在途量。
  uint64_t free_data_cache_size = 0;
  // 已提交写入按请求字节数登记，完成回调再扣回。
  uint64_t outstanding_write_size = 0;
  // 链头指向最近插入或命中的分块。
  struct D3nChunkDataInfo* head;
  // 链尾是按访问顺序淘汰时的首选节点。
  struct D3nChunkDataInfo* tail;

private:
  // 当前回填路径未调用这个私有入口。
  void add_io();

public:
  // 构造仅给出初值，启用前需调用 init 设置目录和链表。
  D3nDataCache();
  // 反复淘汰链尾直到返回零，此处没有等待在途回调。
  ~D3nDataCache() {
    while (lru_eviction() > 0);
  }

  // 目录以斜杠结尾，供本地读写直接追加摘要。
  std::string cache_location;

  // 仅在表项存在且文件大小恰好等于请求字节数时命中。
  bool get(const std::string& oid, const off_t len);
  // 尝试缓存一次读取的结果，放弃回填不会向读请求返回错误。
  void put(bufferlist& bl, unsigned int len, std::string& obj_key);
  // 同步辅助路径写完并关闭文件后登记表项。
  int d3n_io_write(bufferlist& bl, unsigned int len, std::string oid);
  // 返回零表示系统接收了写请求，完成通知另行处理。
  int d3n_libaio_create_write_request(bufferlist& bl, unsigned int len, std::string oid);
  // 回调接管请求，更新分块表和容量后销毁请求。
  void d3n_libaio_write_completion_cb(D3nCacheAioWriteRequest* c);
  // 随机淘汰返回表项大小，空表分支把负一转换成无符号值。
  size_t random_eviction();
  // 从链尾摘取一块，链为空时返回零。
  size_t lru_eviction();

  // 启动时准备缓存目录、字节预算和淘汰策略。
  void init(CephContext *_cct);

  // 调用者持淘汰锁，把新块或刚命中的块接到链头。
  void lru_insert_head(struct D3nChunkDataInfo* o) {
    lsubdout(g_ceph_context, rgw_datacache, 30) << "D3nDataCache: " << __func__ << "()" << dendl;
    // 先让新节点指向旧链头，并清空自己的前驱。
    o->lru_next = head;
    o->lru_prev = nullptr;
    // 非空链需要补上旧链头的反向链接。
    if (head) {
      head->lru_prev = o;
    } else {
      // 首个节点同时充当链尾。
      tail = o;
    }
    head = o;
  }

  // 在链尾追加节点后，它将最先被按访问顺序淘汰。
  void lru_insert_tail(struct D3nChunkDataInfo* o) {
    lsubdout(g_ceph_context, rgw_datacache, 30) << "D3nDataCache: " << __func__ << "()" << dendl;
    o->lru_next = nullptr;
    o->lru_prev = tail;
    // 原尾存在时把它接到新节点之前。
    if (tail) {
      tail->lru_next = o;
    } else {
      // 空链同时建立链头。
      head = o;
    }
    tail = o;
  }

  // 只解除节点链接，调用者决定重新插入还是释放。
  void lru_remove(struct D3nChunkDataInfo* o) {
    lsubdout(g_ceph_context, rgw_datacache, 30) << "D3nDataCache: " << __func__ << "()" << dendl;
    // 没有后继时让前驱接任链尾。
    if (o->lru_next)
      o->lru_next->lru_prev = o->lru_prev;
    else
      tail = o->lru_prev;
    // 没有前驱时让后继接任链头。
    if (o->lru_prev)
      o->lru_prev->lru_next = o->lru_next;
    else
      head = o->lru_next;
    // 清除旧链接，供命中路径重新挂到链头。
    o->lru_next = o->lru_prev = nullptr;
  }
};


// 在底层 RADOS 驱动上覆盖分段读取回调。
template <class T>
class D3nRGWDataCache : public T {

public:
  // 实际缓存实例由底层驱动初始化。
  D3nRGWDataCache() {}

  // 沿用底层初始化结果，失败时原样传递负错误码。
  int init_rados() override {
    int ret;
    ret = T::init_rados();
    if (ret < 0)
      return ret;

    return 0;
  }

  // 根据是否为头对象及分块范围选择读取来源。
  int get_obj_iterate_cb(const DoutPrefixProvider *dpp, const rgw_raw_obj& read_obj, off_t obj_ofs,
                         off_t read_ofs, off_t len, bool is_head_obj,
                         RGWObjState *astate, void *arg) override;
};

// 按逻辑位置交付读取结果，实际读位置由分块内偏移决定。
template<typename T>
int D3nRGWDataCache<T>::get_obj_iterate_cb(const DoutPrefixProvider *dpp, const rgw_raw_obj& read_obj, off_t obj_ofs,
                                 off_t read_ofs, off_t len, bool is_head_obj,
                                 RGWObjState *astate, void *arg) {
  lsubdout(g_ceph_context, rgw_datacache, 30) << "D3nDataCache::" << __func__ << "(): is head object : " << is_head_obj << dendl;
  librados::ObjectReadOperation op;
  // 迭代器传入同一请求的完成队列、交付位置和客户端回调。
  struct get_obj_data* d = static_cast<struct get_obj_data*>(arg);
  std::string oid, key;

  // 头对象走版本检查和预读路径，不在这里探测本地文件。
  if (is_head_obj) {
    // only when reading from the head object do we need to do the atomic test
    // 将原子条件附加到后续读操作，无法建立条件时终止本段。
    int r = T::append_atomic_test(dpp, astate, op);
    if (r < 0)
      return r;

    // astate can be modified by append_atomic_test
    // coverity[check_after_deref:SUPPRESS]
    if (astate &&
        obj_ofs < astate->data.length()) {
      // 从预读数据取请求覆盖的部分，不能越过本段末尾。
      unsigned chunk_len = std::min((uint64_t)astate->data.length() - obj_ofs, (uint64_t)len);

      // 同步交付已在内存中的前缀，客户端拒收时直接返回。
      r = d->client_cb->handle_data(astate->data, obj_ofs, chunk_len);
      if (r < 0)
        return r;

      // 同时推进剩余长度、交付位置、块内位置和逻辑位置。
      len -= chunk_len;
      d->offset += chunk_len;
      read_ofs += chunk_len;
      obj_ofs += chunk_len;
      // 预读已覆盖整段时无需再提交远端读。
      if (!len)
        return 0;
    }

    rgw_rados_ref ref;
    // 为剩余头数据取得池上下文，失败则保留底层错误。
    r = rgw_get_rados_ref(dpp, d->rgwrados->get_rados_handle(), read_obj, &ref);
    if (r < 0) {
      ldpp_dout(dpp, 4) << "failed to open rados context for " << read_obj << dendl;
      return r;
    }

    ldpp_dout(dpp, 20) << "D3nDataCache::" << __func__ << "(): oid=" << read_obj.oid << " obj-ofs=" << obj_ofs << " read_ofs=" << read_ofs << " len=" << len << dendl;
    // 从已交付前缀之后开始读取，沿用之前附加的条件。
    op.read(read_ofs, len, nullptr, nullptr);

    // 按剩余字节数占用异步读取额度。
    const uint64_t cost = len;
    const uint64_t id = obj_ofs; // use logical object offset for sorting replies

    // 提交后取出当前已完成的批次，可能包含更早的请求。
    auto completed = d->aio->get(ref.obj, rgw::Aio::librados_op(ref.ioctx, std::move(op), d->yield), cost, id);
    // 仅交付从当前逻辑位置起连续的数据，乱序结果留待后续批次。
    return d->flush(std::move(completed));
  } else {
    ldpp_dout(dpp, 20) << "D3nDataCache::" << __func__ << "(): oid=" << read_obj.oid << ", is_head_obj=" << is_head_obj << ", obj-ofs=" << obj_ofs << ", read_ofs=" << read_ofs << ", len=" << len << dendl;
    int r;

    // 非头分块先准备回源操作，命中时改走本地读。
    op.read(read_ofs, len, nullptr, nullptr);

    // 两种来源共用字节额度和逻辑排序键。
    const uint64_t cost = len;
    const uint64_t id = obj_ofs; // use logical object offset for sorting replies
    // 缓存按底层分块对象名寻址。
    oid = read_obj.oid;

    rgw_rados_ref ref;
    // 先取得对象引用，失败时不再尝试本地读取。
    r = rgw_get_rados_ref(dpp, d->rgwrados->get_rados_handle(), read_obj, &ref);
    if (r < 0) {
      ldpp_dout(dpp, 4) << "failed to open rados context for " << read_obj << dendl;
      return r;
    }

    // 从对象属性判断读取的数据是否涉及压缩或加密。
    const bool is_compressed = (astate->attrset.find(RGW_ATTR_COMPRESSION) != astate->attrset.end());
    const bool is_encrypted = (astate->attrset.find(RGW_ATTR_CRYPT_MODE) != astate->attrset.end());
    // 非零块内偏移、大小不一致或带变换属性时绕过缓存。
    if (read_ofs != 0 || astate->size != astate->accounted_size || is_compressed || is_encrypted) {
      // 标志属于整个读取上下文，后续交付也会检查它。
      d->d3n_bypass_cache_write = true;
      lsubdout(g_ceph_context, rgw, 5) << "D3nDataCache: " << __func__ << "(): Note - bypassing datacache: oid=" << read_obj.oid << ", read_ofs!=0 = " << read_ofs << ", size=" << astate->size << " != accounted_size=" << astate->accounted_size << ", is_compressed=" << is_compressed << ", is_encrypted=" << is_encrypted  << dendl;
      // 直接从原始对象读取，仍通过同一完成队列保持顺序。
      auto completed = d->aio->get(ref.obj, rgw::Aio::librados_op(ref.ioctx, std::move(op), d->yield), cost, id);
      r = d->flush(std::move(completed));
      return r;
    }

    // 表项和文件长度都匹配才发起本地读取。
    if (d->rgwrados->d3n_data_cache->get(oid, len)) {
      // Read From Cache
      ldpp_dout(dpp, 20) << "D3nDataCache: " << __func__ << "(): READ FROM CACHE: oid=" << read_obj.oid << ", obj-ofs=" << obj_ofs << ", read_ofs=" << read_ofs << ", len=" << len << dendl;
      // 查表已释放锁，实际文件读取的结果仍需通过完成队列检查。
      auto completed = d->aio->get(ref.obj, rgw::Aio::d3n_cache_op(dpp, d->yield, read_ofs, len, d->rgwrados->d3n_data_cache->cache_location), cost, id);
      r = d->flush(std::move(completed));
      // 交付失败时向上传错，此分支没有再次回源。
      if (r < 0) {
        lsubdout(g_ceph_context, rgw, 0) << "D3nDataCache: " << __func__ << "(): Error: failed to drain/flush, r= " << r << dendl;
      }
      return r;
    } else {
      // Write To Cache
      ldpp_dout(dpp, 20) << "D3nDataCache: " << __func__ << "(): WRITE TO CACHE: oid=" << read_obj.oid << ", obj-ofs=" << obj_ofs << ", read_ofs=" << read_ofs << " len=" << len << dendl;
      // 未命中先读 RADOS，等 flush 按序交付后再决定是否回填。
      auto completed = d->aio->get(ref.obj, rgw::Aio::librados_op(ref.ioctx, std::move(op), d->yield), cost, id);
      return d->flush(std::move(completed));
    }
  }
  lsubdout(g_ceph_context, rgw, 1) << "D3nDataCache: " << __func__ << "(): Warning: Check head object cache handling flow, oid=" << read_obj.oid << dendl;

  return 0;
}

