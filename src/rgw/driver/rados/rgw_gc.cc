// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_gc.h"

#include "rgw_tools.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "include/scope_guard.h"
#include "include/rados/librados.hpp"
#include "cls/rgw/cls_rgw_client.h"
#include "cls/rgw_gc/cls_rgw_gc_client.h"
#include "cls/refcount/cls_refcount_client.h"
#include "cls/version/cls_version_client.h"
#include "rgw_perf_counters.h"
#include "cls/lock/cls_lock_client.h"
#include "include/random.h"
#include "rgw_gc_log.h"

#include <list> // XXX
#include <sstream>
#include "xxhash.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;
using namespace librados;

// 回收日志对象名按此前缀拼接十进制分片号。
static string gc_oid_prefix = "gc";
// 各网关在同一分片对象上以此锁名竞争处理权。
static string gc_index_lock_name = "gc_process";

// 绑定存储实例并为每个回收分片尝试建立新版队列。
void RGWGC::initialize(CephContext *_cct, RGWRados *_store, optional_yield y) {
  cct = _cct;
  store = _store;

  // 以分片算法支持的上限约束配置，后续哈希和数组使用同一范围。
  max_objs = min(static_cast<int>(cct->_conf->rgw_gc_max_objs), rgw_shards_max());

  // 名称表由回收器持有，直到工作线程退出后释放。
  obj_names = new string[max_objs];

  // 为每个下标构造稳定的 gc.N 对象名。
  for (int i = 0; i < max_objs; i++) {
    obj_names[i] = gc_oid_prefix;
    char buf[32];
    snprintf(buf, 32, ".%d", i);
    obj_names[i].append(buf);

    // 启动时尚未检查旧索引是否排空，每个分片都从兼容读取开始。
    auto it = transitioned_objects_cache.begin() + i;
    transitioned_objects_cache.insert(it, false);

    //version = 0 -> not ready for transition
    //version = 1 -> marked ready for transition
    librados::ObjectWriteOperation op;
    // 非排他创建允许在已有旧索引对象上尝试初始化。
    op.create(false);
    // 队列容量按字节配置，延后记录上限在这里传零。
    const uint64_t queue_size = cct->_conf->rgw_gc_max_queue_size;
    // 将版本零检查和版本一发布与初始化合并。
    gc_log_init2(op, queue_size, 0);
    // 此处不检查各分片的返回值，后续发送仍会根据写入结果决定是否回退。
    store->gc_operate(this, obj_names[i], std::move(op), y);
  }
}

// 释放本地名称数组，池中的日志留给后续扫描。
void RGWGC::finalize()
{
  delete[] obj_names;
}

// 同一标签的各段链按相同种子和分片数选址。
int RGWGC::tag_index(const string& tag)
{
  return rgw_shards_mod(XXH64(tag.c_str(), tag.size(), seed), max_objs);
}

// 按编码字节估算值拆分对象链，逐段登记并在首个错误处交还剩余工作。
std::tuple<int, std::optional<cls_rgw_obj_chain>> RGWGC::send_split_chain(const cls_rgw_obj_chain& chain, const std::string& tag, optional_yield y)
{
  ldpp_dout(this, 20) << "RGWGC::send_split_chain - tag is: " << tag << dendl;

  // 非零块大小才启用拆分，零值走整链发送路径。
  if (cct->_conf->rgw_max_chunk_size) {
    cls_rgw_obj_chain broken_chain;
    cls_rgw_gc_set_entry_op op;
    // 每段沿用同一个引用标签，空链的编码开销也要计入预算。
    op.info.tag = tag;
    size_t base_encoded_size = op.estimate_encoded_size();
    // 累计值包含固定开销和本段已加入的各对象描述。
    size_t total_encoded_size = base_encoded_size;

    ldpp_dout(this, 20) << "RGWGC::send_split_chain - rgw_max_chunk_size is: " << cct->_conf->rgw_max_chunk_size << dendl;

    // 按清单顺序试放下一个对象，超限时让它留到下一段。
    for (auto it = chain.objs.begin(); it != chain.objs.end(); it++) {
      ldpp_dout(this, 20) << "RGWGC::send_split_chain - adding obj with name: " << it->key << dendl;
      broken_chain.objs.emplace_back(*it);
      // 这里累计的是对象描述的编码长度，与尾对象数据大小无关。
      total_encoded_size += it->estimate_encoded_size();

      ldpp_dout(this, 20) << "RGWGC::send_split_chain - total_encoded_size is: " << total_encoded_size << dendl;

      // 恰好等于上限仍能保留，超过才回退刚试放的对象。
      if (total_encoded_size > cct->_conf->rgw_max_chunk_size) { //dont add to chain, and send to gc
        // 先从待发送链撤下超限项，再回退迭代器抵消循环末尾的自增。
        broken_chain.objs.pop_back();
        // 此处要求单项连同固定开销能装入一段，否则首项就可能越过起点。
        --it;
        ldpp_dout(this, 20) << "RGWGC::send_split_chain - more than, dont add to broken chain and send chain" << dendl;
        // 等本段登记返回后才能决定是否开始下一段。
        auto ret = send_chain(broken_chain, tag, y);
        // 失败时已成功登记的更早各段仍归后台回收。
        if (ret < 0) {
          // 追加范围从回退后的位置开始，因此本段末项也会再次出现在返回链里。
          broken_chain.objs.insert(broken_chain.objs.end(), it, chain.objs.end()); // add all the remainder objs to the list to be deleted inline
          ldpp_dout(this, 0) << "RGWGC::send_split_chain - send chain returned error: " << ret << dendl;
          return {ret, {broken_chain}};
        }
        // 本段已交给回收日志，下一段重新计算固定开销。
        broken_chain.objs.clear();
        total_encoded_size = base_encoded_size;
      }
    }
    // 循环只在超限时发送，最后未超限的非空段还需登记一次。
    if (!broken_chain.objs.empty()) { //when the chain is smaller than or equal to rgw_max_chunk_size
      ldpp_dout(this, 20) << "RGWGC::send_split_chain - sending leftover objects" << dendl;
      auto ret = send_chain(broken_chain, tag, y);
      // 尾段失败时只交还该段，调用方可据此就地释放引用。
      if (ret < 0) {
        ldpp_dout(this, 0) << "RGWGC::send_split_chain - send chain returned error: " << ret << dendl;
        return {ret, {broken_chain}};
      }
    }
  } else {
    // 禁用拆分后整链只执行一次登记。
    auto ret = send_chain(chain, tag, y);
    if (ret < 0) {
      ldpp_dout(this, 0) << "RGWGC::send_split_chain - send chain returned error: " << ret << dendl;
      // 参数是常量引用，返回的剩余链保留全部对象。
      return {ret, {std::move(chain)}};
    }
  }
  // 空的可选值表示没有交还调用方的清理工作。
  return {0, {}};
}

// 优先登记到新版队列，只有指定兼容错误才改写旧索引。
int RGWGC::send_chain(const cls_rgw_obj_chain& chain, const string& tag, optional_yield y)
{
  ObjectWriteOperation op;
  cls_rgw_gc_obj_info info;
  // 一条记录同时携带尾对象位置和释放引用时要匹配的标签。
  info.chain = chain;
  info.tag = tag;
  // 将最短等待秒数写入入队请求，后台只扫描到期项时据此筛选。
  gc_log_enqueue2(op, cct->_conf->rgw_gc_obj_min_wait, info);

  // 按标签选回收分片，尾对象本身可以位于不同数据池。
  int i = tag_index(tag);

  ldpp_dout(this, 20) << "RGWGC::send_chain - on object name: " << obj_names[i] << "tag is: " << tag << dendl;

  // 等待分片写结果，成功只表示登记完成。
  auto ret = store->gc_operate(this, obj_names[i], std::move(op), y);
  // 除版本检查取消和操作不允许外，其他错误直接交给拆链方。
  if (ret != -ECANCELED && ret != -EPERM) {
    return ret;
  }
  // 重新构造旧格式操作，此回退路径没有附加版本零检查。
  ObjectWriteOperation set_entry_op;
  cls_rgw_gc_set_entry(set_entry_op, cct->_conf->rgw_gc_obj_min_wait, info);
  // 仍写同一分片，并以第二次写入结果作为登记结果。
  return store->gc_operate(this, obj_names[i], std::move(set_entry_op), y);
}

// 异步删除旧索引标签，返回值只说明请求是否已提交。
int RGWGC::remove(int index, const std::vector<string>& tags, AioCompletion **pc, optional_yield y)
{
  ObjectWriteOperation op;
  // 一批标签必须属于同一回收分片。
  cls_rgw_gc_remove(op, tags);

  // 先由局部智能指针托管句柄，提交失败时自动释放。
  aio_completion_ptr c{librados::Rados::aio_create_completion(nullptr, nullptr)};
  // 将索引写交给回收池，稍后由管理器主动等待完成。
  int ret = store->gc_aio_operate(obj_names[index], c.get(), &op);
  // 只有提交成功才填充输出指针并转移释放责任。
  if (ret >= 0) {
    *pc = c.get();
    c.release();
  }
  return ret;
}

// 队列只能按队首条数推进，不能按任意标签跳删。
int RGWGC::remove(int index, int num_entries, optional_yield y)
{
  ObjectWriteOperation op;
  // 计数单位是日志记录，一条记录可以包含多个尾对象。
  cls_rgw_gc_queue_remove_entries(op, num_entries);

  // 等待队首删除结果后再交回扫描方。
  return store->gc_operate(this, obj_names[index], std::move(op), y);
}

// 从旧索引读取一页并解出服务端给出的续读位置。
static int gc_list(const DoutPrefixProvider* dpp, optional_yield y, librados::IoCtx& io_ctx,
                   std::string& oid, std::string& marker, uint32_t max, bool expired_only,
                   std::list<cls_rgw_gc_obj_info>& entries, bool& truncated, std::string& next_marker)
{
  librados::ObjectReadOperation op;
  bufferlist bl;
  // 以当前标记、剩余条数和到期筛选条件构造读取。
  cls_rgw_gc_list(op, marker, max, expired_only, bl);
  // 在指定回收分片执行，结果缓冲区由类方法填充。
  int ret = rgw_rados_operate(dpp, io_ctx, oid, std::move(op), nullptr, y);
  // 读取失败时直接传回错误，避免解码无效结果。
  if (ret < 0) {
    return ret;
  }
  // 解码同时产出记录、截断标志和下一页标记。
  return cls_rgw_gc_list_decode(bl, entries, truncated, next_marker);
}

// 在调用方给出的总条数预算内拼接旧索引和队列的分页结果。
int RGWGC::list(int& index, string& marker, uint32_t max, bool expired_only, std::list<cls_rgw_gc_obj_info>& result, bool& truncated, bool& processing_queue, std::optional<int> shard_id)
{
  // 本次输出从空表开始，续读状态由引用参数另行保留。
  result.clear();
  string next_marker;
  // 此标志只控制本轮是否再查同一分片的队列。
  bool check_queue = false;

  // 指定分片时将循环的排他上界限制到该分片之后。
  int max_index = shard_id.has_value() ? (shard_id.value() + 1) : max_objs;
  if (shard_id.has_value()) {
    // 单分片请求固定起点，分片内仍沿用传入的标记。
    index = shard_id.value();
  }

  // 正常换片时清空上一个分片的标记和临时队列判断。
  for (; index < max_index && result.size() < max; index++, marker.clear(), check_queue = false) {
    std::list<cls_rgw_gc_obj_info> entries, queue_entries;
    int ret = 0;

    //processing_queue is set to true from previous iteration if the queue was under process and probably has more elements in it.
    // 未缓存切换且没有队列续页时，优先读取旧索引。
    if (! transitioned_objects_cache[index] && ! check_queue && ! processing_queue) {
      // 旧索引最多占用本页尚未填满的条数。
      ret = gc_list(this, null_yield, store->gc_pool_ctx, obj_names[index], marker, max - result.size(), expired_only, entries, truncated, next_marker);
      // 允许旧对象缺失，其他读取错误中止本次列举。
      if (ret != -ENOENT && ret < 0) {
        return ret;
      }
      obj_version objv;
      // 另读格式版本判断能否查队列，此处未单独处理读版本错误。
      cls_version_read(store->gc_pool_ctx, obj_names[index], &objv);
      // 旧索引缺失或筛选结果为空时，再判断是否可以停止兼容读取。
      if (ret == -ENOENT || entries.size() == 0) {
        // 版本零没有新版队列可补读，直接换片。
        if (objv.ver == 0) {
          continue;
        } else {
          // 未按到期时间过滤时，空结果直接触发本地切换。
          if (! expired_only) {
            transitioned_objects_cache[index] = true;
            // 旧索引位置不能作为队列的起始位置。
            marker.clear();
          } else {
            std::list<cls_rgw_gc_obj_info> non_expired_entries;
            // 只看过期项可能漏掉未来记录，取消筛选再从当前位置探一条。
            ret = gc_list(this, null_yield, store->gc_pool_ctx, obj_names[index], marker, 1, false, non_expired_entries, truncated, next_marker);
            // 此处仅按探查结果是否为空置位，没有先检查探查返回码。
            if (non_expired_entries.size() == 0) {
              transitioned_objects_cache[index] = true;
              marker.clear();
            }
          }
        }
      }
      // 版本一且本页还有空间时，即使旧索引仍有记录也可补读队列。
      if ((objv.ver == 1) && (entries.size() < max - result.size())) {
        check_queue = true;
        // 首次进入队列从空标记开始。
        marker.clear();
      }
    }
    // 缓存已切换、本页需补读或上页在队列截断时都走这里。
    if (transitioned_objects_cache[index] || check_queue || processing_queue) {
      // 先消费上次的续页标志，返回前再按本页结果设置。
      processing_queue = false;
      // 扣除之前分片和本片旧索引已占的条数后读取队列。
      ret = cls_rgw_gc_queue_list_entries(store->gc_pool_ctx, obj_names[index], marker, (max - result.size()) - entries.size(), expired_only, queue_entries, truncated, next_marker);
      // 队列读取错误直接返回，已有结果可能只覆盖前面的分片。
      if (ret < 0) {
        return ret;
      }
    }
    // 两种来源都没有条目时继续扫描下一个分片。
    if (entries.size() == 0 && queue_entries.size() == 0)
      continue;

    std::list<cls_rgw_gc_obj_info>::iterator iter;
    // 先追加旧索引项，保持两个来源各自的返回顺序。
    for (iter = entries.begin(); iter != entries.end(); ++iter) {
      result.push_back(*iter);
    }

    // 队列记录排在本片旧索引记录之后。
    for (iter = queue_entries.begin(); iter != queue_entries.end(); ++iter) {
      result.push_back(*iter);
    }

    // 将最近一次列举返回的标记传给调用方。
    marker = next_marker;

    // 最后一片直接沿用底层截断状态，无需推测后续分片。
    if (index == max_index - 1) {
      // 只有队列实际返回记录且仍有后续页时才保留队列模式。
      if (queue_entries.size() > 0 && truncated) {
        processing_queue = true;
      } else {
        processing_queue = false;
      }
      /* we cut short here, truncated will hold the correct value */
      return 0;
    }

    // 非末片填满预算后要确定下次从哪一片开始。
    if (result.size() == max) {
      // 队列页被截断时保持当前分片号以继续读取。
      if (queue_entries.size() > 0 && truncated) {
        processing_queue = true;
      } else {
        processing_queue = false;
        // 其他情况直接递增分片号，此早退路径不执行循环尾的标记清空。
        index += 1; //move to next gc object
      }

      /* close approximation, it might be that the next of the objects don't hold
       * anything, in this case truncated should have been false, but we can find
       * that out on the next iteration
       */
      // 尚未检查后续分片是否有记录，先提示调用方继续。
      truncated = true;
      return 0;
    }
  }
  // 扫描自然结束后清除截断和队列续页状态。
  truncated = false;
  processing_queue = false;

  return 0;
}

// 一轮扫描共享在途请求队列，旧索引另按分片和标签统计完成数。
class RGWGCIOManager {
  // 借用扫描方的日志前缀记录异步失败。
  const DoutPrefixProvider* dpp;
  // 从网关配置读取并发和批量清理阈值。
  CephContext *cct;
  // 借用回收器查询分片格式、停止状态并提交日志删除。
  RGWGC *gc;

  // 每个已提交操作保留完成句柄和收尾时需要的定位信息。
  struct IO {
    // 区分释放数据引用和删除旧索引，避免后者再次触发标签记账。
    enum Type {
      // 新建描述符尚未指定操作类型。
      UnknownIO = 0,
      // 尾对象操作成功后可抵扣该标签的待完成数。
      TailIO = 1,
      // 索引操作只需检查批量删除结果。
      IndexIO = 2,
    } type{UnknownIO};
    // 管理器接管提交成功的句柄，消费或析构时释放一次。
    librados::AioCompletion *c{nullptr};
    // 尾对象的原始名称用于定位失败的请求。
    string oid;
    // 回收分片号用于查找对应计数表，负值表示尚未绑定。
    int index{-1};
    // 尾对象所属引用标签，同一分片内按此键归集完成数。
    string tag;
  };

  // 按提交顺序等待，底层先完成的后续请求也要等到出队才记账。
  deque<IO> ios;
  // 每个分片各自缓冲已满足删除条件的旧标签。
  vector<std::vector<string> > remove_tags;
  /* tracks the number of remaining shadow objects for a given tag in order to
   * only remove the tag once all shadow objects have themselves been removed
   */
  // 分片内按标签记录尚未确认成功的尾对象数。
  vector<map<string, size_t> > tag_io_size;

#define MAX_AIO_DEFAULT 10
  // 调度前仅当队列长度严格大于此阈值才回收句柄。
  size_t max_aio{MAX_AIO_DEFAULT};

public:
  // 本轮使用初始化时确定的分片布局和当前并发配置。
  RGWGCIOManager(const DoutPrefixProvider* _dpp, CephContext *_cct, RGWGC *_gc) : dpp(_dpp),
                                                                                  cct(_cct),
                                                                                  gc(_gc) {
    // 用配置值覆盖成员默认值。
    max_aio = cct->_conf->rgw_gc_max_concurrent_io;
    // must match obj_names[] / transitioned_objects_cache sized in initialize()
    // 两张表都按回收分片下标直接访问。
    remove_tags.resize(gc->get_max_objs());
    tag_io_size.resize(gc->get_max_objs());
  }

  // 提前退出时放弃剩余句柄的本地引用，不等待也不据此清除日志。
  ~RGWGCIOManager() {
    for (auto io : ios) {
      io.c->release();
    }
  }

  // 在提交下一次引用释放前消化积压的完成结果。
  int schedule_io(IoCtx *ioctx, const string& oid, ObjectWriteOperation *op,
		  int index, const string& tag) {
    // 等于阈值时仍可再提交一个请求。
    while (ios.size() > max_aio) {
      // 限流期间收到退出请求就跳过新提交，外层随后检查停止标记。
      if (gc->going_down()) {
        return 0;
      }
      // 等待最早提交的操作，它可能来自另一个分片。
      auto ret = handle_next_completion();
      //Return error if we are using queue, else ignore it
      // 按当前调度分片的格式决定是否传播旧请求的失败。
      if (gc->transitioned_objects_cache[index] && ret < 0) {
        return ret;
      }
    }

    // 未移交前由局部指针负责释放完成句柄。
    aio_completion_ptr c{librados::Rados::aio_create_completion(nullptr, nullptr)};
    // 在尾对象所在池异步执行已组装的引用释放。
    int ret = ioctx->aio_operate(oid, c.get(), op);
    // 提交失败不加入在途队列，也不会产生成功记账。
    if (ret < 0) {
      return ret;
    }
    // 用分片和标签把完成结果关联回原始链。
    ios.push_back(IO{IO::TailIO, c.get(), oid, index, tag});
    // 句柄交给在途队列，局部指针不再释放。
    c.release();

    return 0;
  }

  // 消费最早提交的一项，只有成功的旧格式尾操作才推进标签计数。
  int handle_next_completion() {
    ceph_assert(!ios.empty());
    // 队首保留到结果处理完毕，后续清理可能向队尾追加请求。
    IO& io = ios.front();
    // 等到完成后读取操作结果，提交时的返回值不能替代它。
    io.c->wait_for_complete();
    int ret = io.c->get_return_value();
    // 结果已复制，后续记账无需再访问完成句柄。
    io.c->release();

    // 重扫时对象可能早已不存在，按清理目标已达成处理。
    if (ret == -ENOENT) {
      ret = 0;
    }

    // 旧索引删除完成后只检查错误，不再递减尾对象计数。
    if (io.type == IO::IndexIO && ! gc->transitioned_objects_cache[io.index]) {
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "WARNING: gc cleanup of tags on gc shard index=" <<
	  io.index << " returned error, ret=" << ret << dendl;
      }
      goto done;
    }

    // 失败的尾操作不抵扣计数，使旧标签仍可供以后重扫。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "WARNING: gc could not remove oid=" << io.oid <<
	", ret=" << ret << dendl;
      goto done;
    }

    // 队列按整页清理，只有旧格式需要逐标签确认。
    if (! gc->transitioned_objects_cache[io.index]) {
      schedule_tag_removal(io.index, io.tag);
    }

  done:
    // 无论成功或失败都只消费一次该句柄的结果。
    ios.pop_front();
    return ret;
  }

  /* This is a request to schedule a tag removal. It will be called once when
   * there are no shadow objects. But it will also be called for every shadow
   * object when there are any. Since we do not want the tag to be removed
   * until all shadow objects have been successfully removed, the scheduling
   * will not happen until the shadow object count goes down to zero
   */
  // 空链直接进入待删批次，非空链等最后一个成功结果。
  void schedule_tag_removal(int index, string tag) {
    // 在所属分片查找该标签开始扫描时登记的总数。
    auto& ts = tag_io_size[index];
    auto ts_it = ts.find(tag);
    // 有计数时本次调用对应一个已成功处理的尾对象。
    if (ts_it != ts.end()) {
      auto& size = ts_it->second;
      --size;
      // wait all shadow obj delete return
      // 尚有未确认对象就保留标签，避免丢失重试入口。
      if (size != 0)
        return;

      // 计数归零后移除临时状态，转入批量删除阶段。
      ts.erase(ts_it);
    }

    auto& rt = remove_tags[index];

    // 将可清理标签加入本片缓冲区。
    rt.push_back(tag);
    // 达到按标签数配置的阈值就提交，不必等整轮结束。
    if (rt.size() >= (size_t)cct->_conf->rgw_gc_max_trim_chunk) {
      flush_remove_tags(index, rt);
    }
  }

  // 在发出首个异步请求前登记整链大小，避免早到的完成提前清掉标签。
  void add_tag_io_size(int index, string tag, size_t size) {
    auto& ts = tag_io_size[index];
    // 同一分片已有此键时插入不会覆盖未完成的计数。
    ts.emplace(tag, size);
  }

  // 等待共享队列内的请求，保留最后一次负返回值。
  int drain_ios() {
    int ret_val = 0;
    // 完成处理可能新增索引请求，持续取到队列为空。
    while (!ios.empty()) {
      // 正在停机时不再等待，返回可重试错误阻止队列推进。
      if (gc->going_down()) {
        return -EAGAIN;
      }
      // 即使一次失败仍继续收集其他请求的结果。
      auto ret = handle_next_completion();
      // 成功结果不会覆盖此前记下的失败。
      if (ret < 0) {
        ret_val = ret;
      }
    }
    return ret_val;
  }

  // 正常轮末先结算尾对象，再提交并等待零散的旧标签删除。
  void drain() {
    // 第一轮等待让成功的尾对象都能进入标签记账。
    drain_ios();
    // 提交各片尚未凑满阈值的批次。
    flush_remove_tags();
    /* the tags draining might have generated more ios, drain those too */
    // 第二轮等待消费新增的索引操作，错误不向扫描入口汇总。
    drain_ios();
  }

  // 将一片积累的标签异步交给旧索引删除接口。
  void flush_remove_tags(int index, vector<string>& rt) {
    IO index_io;
    // 标明这是索引完成事件，避免重复触发尾对象计数。
    index_io.type = IO::IndexIO;
    index_io.index = index;

    ldpp_dout(dpp, 20) << __func__ <<
      " removing entries from gc log shard index=" << index << ", size=" <<
      rt.size() << ", entries=" << rt << dendl;

    // 离开作用域就清空本地批次，提交失败也留待以后从日志重新发现。
    auto rt_guard = make_scope_guard(
      [&]
	{
	  rt.clear();
	}
      );

    // 成功时接管完成句柄，此时仍不知道最终删除结果。
    int ret = gc->remove(index, rt, &index_io.c, null_yield);
    // 提交失败没有可等待的句柄，直接结束本批。
    if (ret < 0) {
      /* we already cleared list of tags, this prevents us from
       * ballooning in case of a persistent problem
       */
      ldpp_dout(dpp, 0) << "WARNING: failed to remove tags on gc shard index=" <<
	index << " ret=" << ret << dendl;
      return;
    }
    // 旧格式在提交成功时统计标签数，完成错误可能稍后才出现。
    if (perfcounter) {
      /* log the count of tags retired for rate estimation */
      perfcounter->inc(l_rgw_gc_retire, rt.size());
    }
    // 将索引删除与尾对象操作放进同一个等待队列。
    ios.push_back(index_io);
  }

  // 遍历所有分片，把旧格式剩余标签逐片交给批量删除。
  void flush_remove_tags() {
    int index = 0;
    for (auto& rt : remove_tags) {
      // 已切换队列的分片通过队首计数推进，跳过标签清理。
      if (! gc->transitioned_objects_cache[index]) {
        flush_remove_tags(index, rt);
      }
      // 即使跳过该片也要保持下标和下一组缓冲对应。
      ++index;
    }
  }

  // 同步推进队首并按实际调用结果决定是否累计回收条数。
  int remove_queue_entries(int index, int num_entries, optional_yield y) {
    // 这里固定使用无协程等待方式，传入的让出上下文未转发。
    int ret = gc->remove(index, num_entries, null_yield);
    // 队首删除失败时把错误交回分片扫描，停止继续翻页。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to remove queue entries on index=" <<
	    index << " ret=" << ret << dendl;
      return ret;
    }
    // 新队列在删除操作返回成功后才统计记录数。
    if (perfcounter) {
      /* log the count of tags retired for rate estimation */
      perfcounter->inc(l_rgw_gc_retire, num_entries);
    }
    return 0;
  }
}; // class RGWGCIOManger

// 在分片对象的独占租约内分页调度尾对象回收。
int RGWGC::process(int index, int max_secs, bool expired_only,
                   RGWGCIOManager& io_manager, optional_yield y)
{
  ldpp_dout(this, 20) << "RGWGC::process entered with GC index_shard=" <<
    index << ", max_secs=" << max_secs << ", expired_only=" <<
    expired_only << dendl;

  // 锁名相同但锁附着在各自分片上，其他网关仍可处理不同分片。
  rados::cls::lock::Lock l(gc_index_lock_name);
  // 申请锁之前就开始计算本片的扫描时间。
  utime_t end = ceph_clock_now();

  /* max_secs should be greater than zero. We don't want a zero max_secs
   * to be translated as no timeout, since we'd then need to break the
   * lock and that would require a manual intervention. In this case
   * we can just wait it out. */
  // 非正预算直接要求稍后重试，避免申请无超时的锁。
  if (max_secs <= 0)
    return -EAGAIN;

  // 本地截止时刻和对象锁期限使用同一秒数，循环没有续租。
  end += max_secs;
  utime_t time(max_secs, 0);
  l.set_duration(time);

  // 到回收池的目标分片上申请独占处理权。
  int ret = l.lock_exclusive(&store->gc_pool_ctx, obj_names[index]);
  // 已有处理者就跳过本片，外层仍可扫描其他分片。
  if (ret == -EBUSY) { /* already locked by another gc processor */
    ldpp_dout(this, 10) << "RGWGC::process failed to acquire lock on " <<
      obj_names[index] << dendl;
    return 0;
  }
  // 其他取锁失败直接上报，此时没有锁需要释放。
  if (ret < 0)
    return ret;

  // 每次取得分片都从空位置开始，未清除的记录仍能再次被发现。
  string marker;
  string next_marker;
  bool truncated = false;
  // 数据池上下文与回收池分离，换池时重建。
  IoCtx *ctx = new IoCtx;
  do {
    // 每页最多取一百条回收记录，每条可含多个对象。
    int max = 100;
    std::list<cls_rgw_gc_obj_info> entries;

    // 页内返回码只控制本片流程，公共收尾不回传它。
    int ret = 0;

    // 本地尚未切到队列时先读旧索引。
    if (! transitioned_objects_cache[index]) {
      ret = gc_list(this, y, store->gc_pool_ctx, obj_names[index], marker, max, expired_only, entries, truncated, next_marker);
      ldpp_dout(this, 20) <<
      "RGWGC::process cls_rgw_gc_list returned with returned:" << ret <<
      ", entries.size=" << entries.size() << ", truncated=" << truncated <<
      ", next_marker='" << next_marker << "'" << dendl;
      obj_version objv;
      // 另查版本确认是否已有队列，读取结果没有单独判错。
      cls_version_read(store->gc_pool_ctx, obj_names[index], &objv);
      // 版本一且当前页为空才尝试确认旧索引已经耗尽。
      if ((objv.ver == 1) && entries.size() == 0) {
        std::list<cls_rgw_gc_obj_info> non_expired_entries;
        // 去掉到期过滤并从当前标记再查一条，防止跳过尚未到期的旧项。
        ret = gc_list(this, y, store->gc_pool_ctx, obj_names[index], marker, 1, false, non_expired_entries, truncated, next_marker);
        // 这里依据结果数量切换，探查失败且为空也会进入该分支。
        if (non_expired_entries.size() == 0) {
          transitioned_objects_cache[index] = true;
          // 切换存储格式后丢弃旧索引标记，从队首读取。
          marker.clear();
          ldpp_dout(this, 20) << "RGWGC::process cls_rgw_gc_list returned NO non expired entries, so setting cache entry to TRUE" << dendl;
        } else {
          // 仍可见旧项就结束本片，本轮不处理新版队列。
          ret = 0;
          goto done;
        }
      }
      // 版本零且没有可处理的旧记录时无需尝试队列。
      if ((objv.ver == 0) && (ret == -ENOENT || entries.size() == 0)) {
        ret = 0;
        goto done;
      }
    }

    // 已切换的分片直接按队列位置和到期条件取一页。
    if (transitioned_objects_cache[index]) {
      ret = cls_rgw_gc_queue_list_entries(store->gc_pool_ctx, obj_names[index], marker, max, expired_only, entries, truncated, next_marker);
      ldpp_dout(this, 20) <<
      "RGWGC::process cls_rgw_gc_queue_list_entries returned with return value:" << ret <<
      ", entries.size=" << entries.size() << ", truncated=" << truncated <<
      ", next_marker='" << next_marker << "'" << dendl;
      // 空页先进入收尾，返回错误但没有条目时也不会走下方判错。
      if (entries.size() == 0) {
        ret = 0;
        goto done;
      }
    }

    // 其余读错误中断本片，转到统一释放锁的路径。
    if (ret < 0)
      goto done;

    // 提前保存下一页位置，只有处理完本页且仍截断才会使用。
    marker = next_marker;

    // 页内连续访问同一数据池时复用上下文。
    string last_pool;
    std::list<cls_rgw_gc_obj_info>::iterator iter;
    // 以一条日志记录为单位检查时间预算并调度整条对象链。
    for (iter = entries.begin(); iter != entries.end(); ++iter) {
      cls_rgw_gc_obj_info& info = *iter;

      ldpp_dout(this, 20) << "RGWGC::process iterating over entry tag='" <<
	info.tag << "', time=" << info.time << ", chain.objs.size()=" <<
	info.chain.objs.size() << dendl;

      cls_rgw_obj_chain& chain = info.chain;

      utime_t now = ceph_clock_now();
      // 截止后不再开始下一条链，本页队列记录也不会在此处出队。
      if (now >= end) {
        goto done;
      }
      // 只有旧索引能按标签分别删除。
      if (! transitioned_objects_cache[index]) {
        // 空链没有完成事件可等，直接安排删除标签。
        if (chain.objs.empty()) {
          io_manager.schedule_tag_removal(index, info.tag);
        } else {
          // 调度前按完整链长登记，失败或跳过的对象不会获得成功抵扣。
          io_manager.add_tag_io_size(index, info.tag, chain.objs.size());
        }
      }
      // 非空链才需要访问数据池。
      if (! chain.objs.empty()) {
	// 逐个取出清单记录的原始位置和定位键。
	for (const auto& obj : chain.objs) {
	  // 池名改变时丢弃旧上下文，避免向上一池提交写操作。
	  if (obj.pool != last_pool) {
	    delete ctx;
	    ctx = new IoCtx;
	    // 用尾对象记录中的池名打开数据池。
	    ret = rgw_init_ioctx(this, store->get_rados_handle(), obj.pool, *ctx);
	    if (ret < 0) {
	      // 队列模式遇到缺池以外的打开错误时保留整页并退出。
	      if (ret != -ENOENT && transitioned_objects_cache[index]) {
		goto done;
	      }
	      // 清空复用标记，让下一对象重新尝试打开池。
	      last_pool = "";
	      ldpp_dout(this, 0) << "ERROR: failed to create ioctx pool=" <<
		obj.pool << dendl;
	      // 缺池或旧模式打开失败时跳过当前对象，不产生完成事件。
	      continue;
	    }
	    last_pool = obj.pool;
	  }

	  // 每个对象都重新设置定位键，即使数据池相同也可能映射到不同位置。
	  ctx->locator_set_key(obj.loc);
	  // 即使池已满也允许尝试这次释放操作。
	  ctx->set_pool_full_try(); // allow deletion at pool quota limit

	  // 清单中保存的已经是底层对象名，无需再按桶名编码。
	  const string& oid = obj.key.name; /* just stored raw oid there */

	  ldpp_dout(this, 5) << "RGWGC::process removing " << obj.pool <<
	    ":" << obj.key.name << dendl;
	  ObjectWriteOperation op;
	  // 按标签释放引用并允许隐式引用，类方法仅在最后一个引用消失时删除对象。
	  cls_refcount_put(op, info.tag, true);

	  // 将尾对象写与回收分片及标签一起交给本轮管理器。
	  ret = io_manager.schedule_io(ctx, oid, &op, index, info.tag);
	  // 这里可能收到本次提交错误，也可能收到限流期间取出的完成错误。
	  if (ret < 0) {
	    ldpp_dout(this, 0) <<
	      "WARNING: failed to schedule deletion for oid=" << oid << dendl;
      // 队列不能跳过失败项推进队首，旧索引则可继续处理其他标签。
      if (transitioned_objects_cache[index]) {
        //If deleting oid failed for any of them, we will not delete queue entries
        goto done;
      }
	  }
	  // 停止请求让本片直接收尾，未删除的日志留待后续扫描。
	  if (going_down()) {
	    // leave early, even if tag isn't removed, it's ok since it
	    // will be picked up next time around
	    goto done;
	  }
	} // chains loop
      } // else -- chains not empty
    } // entries loop
    // 队列以整页为删除单位，空链记录也计入页长。
    if (transitioned_objects_cache[index] && entries.size() > 0) {
      // 等待共享队列内全部在途操作，可能同时结算其他分片。
      ret = io_manager.drain_ios();
      // 任何返回的失败都会阻止本页出队。
      if (ret < 0) {
        goto done;
      }
      //Remove the entries from the queue
      ldpp_dout(this, 5) << "RGWGC::process removing entries, marker: " << marker << dendl;
      // 按本页记录数移除队首，下一页标记不参与这次删除。
      ret = io_manager.remove_queue_entries(index, entries.size(), null_yield);
      // 删除失败就停止翻页，后续扫描可重新看到仍保留的记录。
      if (ret < 0) {
        ldpp_dout(this, 0) <<
          "WARNING: failed to remove queue entries" << dendl;
        goto done;
      }
    }
  // 只有列举提示截断才在同一租约下继续读取。
  } while (truncated);

done:
  /* we don't drain here, because if we're going down we don't want to
   * hold the system if backend is unresponsive
   */
  // 统一尝试解锁，旧索引在途操作可以留到外层再等待。
  l.unlock(&store->gc_pool_ctx, obj_names[index]);
  // 销毁当前数据池上下文，已交出的完成句柄仍由管理器持有。
  delete ctx;

  // 取锁后的多条错误路径也返回零，不能据此判断整片已清空。
  return 0;
}

// 为一轮扫描建立共享管理器，按指定范围逐片申请处理权。
int RGWGC::process(bool expired_only, optional_yield y, std::optional<int> shard_id)
{
  // 每个分片单独使用此秒数预算。
  int max_secs = cct->_conf->rgw_gc_processor_max_time;

  // 跨分片复用在途队列和各片独立的标签计数。
  RGWGCIOManager io_manager(this, store->ctx(), this);

  // 指定分片时只调用一次单片处理入口。
  if (shard_id.has_value()) {
    // Process only the specified shard
    int ret = process(shard_id.value(), max_secs, expired_only, io_manager, y);
    // 预算或取锁错误直接返回，跳过正常轮末等待。
    if (ret < 0)
      return ret;
  } else {
    // Process all shards with random start
    // 随机化起点以分散多个网关同时竞争的首片。
    const int start = ceph::util::generate_random_number(0, max_objs - 1);
    // 用取模回绕到零，恰好访问每个分片一次。
    for (int i = 0; i < max_objs; i++) {
      int index = (i + start) % max_objs;
      int ret = process(index, max_secs, expired_only, io_manager, y);
      // 单片上报负值便中断余下分片。
      if (ret < 0)
        return ret;
    }
  }
  // 停机时避免继续等待后端，管理器析构只释放剩余句柄。
  if (!going_down()) {
    // 正常扫描结束后统一等待并清理旧标签批次。
    io_manager.drain();
  }

  return 0;
}

// 读取停止方发布的原子退出标记。
bool RGWGC::going_down()
{
  return down_flag;
}

// 将回收器自身作为扫描入口和日志上下文交给线程。
void RGWGC::start_processor()
{
  worker = new GCWorker(this, cct, this);
  // 在线程对象已归本实例持有后启动扫描循环。
  worker->create("rgw_gc");
}

// 先发布退出请求，再唤醒并等待可能存在的后台线程。
void RGWGC::stop_processor()
{
  down_flag = true;
  // 只初始化而未启动后台处理时没有线程需要汇合。
  if (worker) {
    worker->stop();
    // 等线程不再访问回收器后才释放它。
    worker->join();
  }
  delete worker;
  // 清空指针使后续停止调用跳过汇合。
  worker = NULL;
}

unsigned RGWGC::get_subsys() const
{
  return dout_subsys;
}

std::ostream& RGWGC::gen_prefix(std::ostream& out) const
{
  return out << "garbage collection: ";
}

// 后台只回收到期记录，按两轮开始时刻之间的目标间隔调度。
void *RGWGC::GCWorker::entry() {
  do {
    // 记录扫描开始时间，后面从等待周期中扣除实际耗时。
    utime_t start = ceph_clock_now();
    ldpp_dout(dpp, 2) << "garbage collection: start" << dendl;
    // 线程不传协程上下文，扫描全部分片并启用到期过滤。
    int r = gc->process(true, null_yield);
    // 扫描错误只记日志，仍按正常周期重试。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: garbage collection process() returned error r=" << r << dendl;
    }
    ldpp_dout(dpp, 2) << "garbage collection: stop" << dendl;

    // 已收到退出请求时不再进入定时休眠。
    if (gc->going_down())
      break;

    utime_t end = ceph_clock_now();
    // 将结束时刻换算成这一轮的耗时。
    end -= start;
    int secs = cct->_conf->rgw_gc_processor_period;

    // 耗时整秒数已达到周期时直接检查是否继续下一轮。
    if (secs <= end.sec())
      continue; // next round

    // 只等待剩余整秒，避免在扫描耗时之外再等一个完整周期。
    secs -= end.sec();

    // 互斥锁仅覆盖等待交接，扫描期间停止方无需等待这把锁。
    std::unique_lock locker{lock};
    // 等待时释放锁，唤醒或超时后重新持锁，入睡前没有在锁内复查退出标志。
    cond.wait_for(locker, std::chrono::seconds(secs));
  // 每轮结束重新读取退出标志，通知本身不决定是否停止。
  } while (!gc->going_down());

  return NULL;
}

// 用等待方的互斥锁协调唤醒，退出标志由外层提前设置。
void RGWGC::GCWorker::stop()
{
  std::lock_guard l{lock};
  // 通知只唤醒已在等待的线程，不能中断正在执行的后端请求。
  cond.notify_all();
}
